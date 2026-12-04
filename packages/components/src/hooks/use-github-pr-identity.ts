import { CloudCapabilityUnavailableError } from '@lody/platform';
import { usePlatformCapability } from '@lody/platform/react';
import {
  createGitHubRateLimitError,
  isGitHubRateLimitResponse,
  type GitHubRateLimitError,
} from '@lody/shared';
import {
  useLegacyWorkspaceMutation,
  useLegacyWorkspaceQuery,
} from '@/hooks/use-legacy-workspace-query';
import { useGithubWorkspaceQuery, useGithubWorkspaceStatus } from './use-github-workspace';
import { useLegacyWorkspaceQueryStatus } from './use-workspace-feature';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { withGitHubTokenRetry, withGitHubOperationTokenRetry } from '@/lib/github-token';
import { cloudOperations } from '@/lib/cloud-api-operations';
import { useAuthenticatedConvex } from './use-authenticated-convex';

const HOSTED_UNLINKED_ERROR_CODES = new Set([
  'repo_not_linked',
  'installation_not_found',
  'repo_not_authorized',
]);

const PUBLIC_REPO_PROBE_TTL_MS = 60_000;
const PUBLIC_REPO_PROBE_CACHE_MAX = 100;

type PublicRepoMetadata = {
  id: number;
  fullName: string;
};

type PublicRepoProbeResult =
  | { kind: 'public'; id: number; fullName: string }
  | { kind: 'rate_limit'; error: GitHubRateLimitError }
  | { kind: 'unavailable' };

type CachedPublicRepoEntry = PublicRepoMetadata & {
  expiresAt: number;
};

type InFlightPublicProbe = {
  promise: Promise<PublicRepoProbeResult>;
  controller: AbortController;
  subscribers: number;
};

type PublicRepoProbeStore = {
  cache: Map<string, CachedPublicRepoEntry>;
  inFlight: Map<string, InFlightPublicProbe>;
};

const publicProbeStores = new WeakMap<typeof fetch, PublicRepoProbeStore>();

function getPublicProbeStore(): PublicRepoProbeStore {
  const fetcher = globalThis.fetch;
  let store = publicProbeStores.get(fetcher);
  if (!store) {
    store = { cache: new Map(), inFlight: new Map() };
    publicProbeStores.set(fetcher, store);
  }
  return store;
}

function readCachedPublicRepository(repoFullName: string): PublicRepoMetadata | null {
  const cacheKey = repoFullName.toLowerCase();
  const { cache } = getPublicProbeStore();
  const entry = cache.get(cacheKey);
  if (!entry) return null;
  if (entry.expiresAt <= Date.now()) {
    cache.delete(cacheKey);
    return null;
  }
  return { id: entry.id, fullName: entry.fullName };
}

function writeCachedPublicRepository(repoFullName: string, metadata: PublicRepoMetadata): void {
  const cacheKey = repoFullName.toLowerCase();
  const { cache } = getPublicProbeStore();
  cache.delete(cacheKey);
  cache.set(cacheKey, { ...metadata, expiresAt: Date.now() + PUBLIC_REPO_PROBE_TTL_MS });
  while (cache.size > PUBLIC_REPO_PROBE_CACHE_MAX) {
    const oldestKey = cache.keys().next().value;
    if (oldestKey === undefined) break;
    cache.delete(oldestKey);
  }
}

function probePublicRepository(
  repoFullName: string,
  options: { bypassCache: boolean; signal: AbortSignal }
): Promise<PublicRepoProbeResult> {
  if (!/^[\w.-]+\/[\w.-]+$/.test(repoFullName)) {
    return Promise.resolve({ kind: 'unavailable' });
  }
  if (!options.bypassCache) {
    const cached = readCachedPublicRepository(repoFullName);
    if (cached) {
      return Promise.resolve({ kind: 'public', id: cached.id, fullName: cached.fullName });
    }
  }
  const store = getPublicProbeStore();
  const cacheKey = repoFullName.toLowerCase();
  let entry = !options.bypassCache ? store.inFlight.get(cacheKey) : undefined;
  if (!entry) {
    const controller = new AbortController();
    const requestEntry: InFlightPublicProbe = {
      controller,
      subscribers: 0,
      promise: Promise.resolve({ kind: 'unavailable' }),
    };
    requestEntry.promise = (async (): Promise<PublicRepoProbeResult> => {
      try {
        const response = await fetch(`https://api.github.com/repos/${repoFullName}`, {
          headers: { Accept: 'application/vnd.github+json' },
          credentials: 'omit',
          redirect: 'error',
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]),
        });
        if (!response.ok) {
          const text = typeof response.text === 'function' ? await response.text() : '';
          if (isGitHubRateLimitResponse(response, text)) {
            return { kind: 'rate_limit', error: createGitHubRateLimitError(response, text) };
          }
          return { kind: 'unavailable' };
        }
        const repository = (await response.json()) as {
          id?: number;
          private?: boolean;
          full_name?: string;
        };
        if (
          repository.private !== false ||
          !Number.isSafeInteger(repository.id) ||
          repository.id! <= 0 ||
          !repository.full_name ||
          repository.full_name.toLowerCase() !== cacheKey
        ) {
          return { kind: 'unavailable' };
        }
        const metadata = { id: repository.id!, fullName: repository.full_name };
        writeCachedPublicRepository(repoFullName, metadata);
        return { kind: 'public', ...metadata };
      } catch {
        return { kind: 'unavailable' };
      } finally {
        if (store.inFlight.get(cacheKey) === requestEntry) {
          store.inFlight.delete(cacheKey);
        }
      }
    })();
    entry = requestEntry;
    if (!options.bypassCache) {
      store.inFlight.set(cacheKey, requestEntry);
    }
  }
  if (options.signal.aborted) {
    return Promise.resolve({ kind: 'unavailable' });
  }
  const activeEntry = entry;
  activeEntry.subscribers += 1;
  let released = false;
  const release = () => {
    if (released) return;
    released = true;
    activeEntry.subscribers = Math.max(0, activeEntry.subscribers - 1);
    if (activeEntry.subscribers === 0) {
      activeEntry.controller.abort();
      if (store.inFlight.get(cacheKey) === activeEntry) {
        store.inFlight.delete(cacheKey);
      }
    }
  };
  options.signal.addEventListener('abort', release, { once: true });
  return activeEntry.promise.finally(() => {
    options.signal.removeEventListener('abort', release);
  });
}

function isHostedUnlinkedTokenError(error: unknown): error is Error {
  if (
    error instanceof CloudCapabilityUnavailableError &&
    error.capability === 'githubIntegration'
  ) {
    return true;
  }
  return (
    error instanceof Error &&
    'code' in error &&
    typeof (error as { code?: unknown }).code === 'string' &&
    HOSTED_UNLINKED_ERROR_CODES.has((error as { code: string }).code)
  );
}

/** Hosted identity authorizes writes; anonymous GitHub access only authorizes reads. */
export function useGitHubPrIdentity({
  workspaceId,
  sessionId,
  repoFullName,
  prNumber,
  enabled = true,
  visible = true,
}: {
  workspaceId?: string | null;
  sessionId?: string;
  repoFullName?: string | null;
  prNumber?: number | null;
  enabled?: boolean;
  visible?: boolean;
}) {
  const { t } = useTranslation();
  const { isAuthenticated } = useAuthenticatedConvex();
  const hasHostedGitHub = usePlatformCapability('githubIntegration');
  const requestedRepoFullName = repoFullName?.trim() || null;
  const legacyStatus = useLegacyWorkspaceQueryStatus(workspaceId);
  const legacyQueriesEnabled = hasHostedGitHub && legacyStatus === 'allowed';
  const encryptedGithubMode = hasHostedGitHub && legacyStatus === 'blocked';
  const localPublicOnlyMode = !hasHostedGitHub;
  const githubStatus = useGithubWorkspaceStatus(workspaceId);
  const hasBaseInputs = Boolean(
    enabled && workspaceId && requestedRepoFullName && prNumber && prNumber > 0
  );
  const hasInputs = legacyQueriesEnabled && hasBaseInputs;
  const serverVersions = useLegacyWorkspaceQuery(
    cloudOperations.github.getPrCacheVersions,
    hasInputs
      ? {
          workspaceId: workspaceId!,
          repoFullName: requestedRepoFullName!,
          prNumber: prNumber!,
          ...(sessionId ? { sessionId } : {}),
        }
      : 'skip'
  );
  const workspaceRepos = useGithubWorkspaceQuery(
    cloudOperations.github.getWorkspaceRepositories,
    encryptedGithubMode && hasBaseInputs && githubStatus === 'allowed'
      ? { workspaceId: workspaceId! }
      : 'skip'
  );
  const matchedWorkspaceRepo = useMemo(() => {
    if (!encryptedGithubMode || !requestedRepoFullName || !workspaceRepos) return null;
    const normalized = requestedRepoFullName.toLowerCase();
    return (
      workspaceRepos.find(
        (repo) =>
          repo.fullName.toLowerCase() === normalized && Number.isSafeInteger(repo.id) && repo.id > 0
      ) ?? null
    );
  }, [encryptedGithubMode, requestedRepoFullName, workspaceRepos]);
  const resolveLegacy = useLegacyWorkspaceMutation(
    cloudOperations.github.resolveLegacyPrRepositoryIdentity
  );
  const key = JSON.stringify([workspaceId, sessionId, requestedRepoFullName, prNumber]);
  const [hostedAccessDenied, setHostedAccessDenied] = useState<{
    key: string;
    error: Error;
  } | null>(null);
  const [publicRepository, setPublicRepository] = useState<{
    key: string;
    id: number;
    fullName: string;
  } | null>(null);
  const [publicRateLimit, setPublicRateLimit] = useState<{
    key: string;
    error: GitHubRateLimitError;
  } | null>(null);
  const [publicAttempt, setPublicAttempt] = useState(0);
  const [publicProbeDoneKey, setPublicProbeDoneKey] = useState<string | null>(null);
  const isHostedAccessDenied = hostedAccessDenied?.key === key;
  const linkedRepositoryId = legacyQueriesEnabled
    ? serverVersions?.repositoryId
    : encryptedGithubMode
      ? matchedWorkspaceRepo?.id
      : undefined;
  const resolvedRepoFullName = legacyQueriesEnabled
    ? serverVersions?.repoFullName
    : encryptedGithubMode
      ? matchedWorkspaceRepo?.fullName
      : undefined;
  const probeRepoFullName = resolvedRepoFullName ?? requestedRepoFullName;
  const ready = legacyQueriesEnabled
    ? hasInputs &&
      !isHostedAccessDenied &&
      !serverVersions?.identityPending &&
      (!sessionId ||
        (typeof linkedRepositoryId === 'number' && Boolean(serverVersions?.repoFullName)))
    : encryptedGithubMode &&
      hasBaseInputs &&
      !isHostedAccessDenied &&
      typeof linkedRepositoryId === 'number' &&
      Boolean(resolvedRepoFullName);
  const unresolved = legacyQueriesEnabled
    ? hasInputs && !ready && (isHostedAccessDenied || serverVersions !== undefined)
    : encryptedGithubMode
      ? hasBaseInputs &&
        !ready &&
        (isHostedAccessDenied ||
          githubStatus === 'blocked' ||
          (githubStatus === 'allowed' && workspaceRepos !== undefined))
      : localPublicOnlyMode && hasBaseInputs;
  const cachedPublicRepository =
    unresolved && probeRepoFullName && publicAttempt === 0
      ? readCachedPublicRepository(probeRepoFullName)
      : null;
  const matchedCachedPublicRepository =
    cachedPublicRepository &&
    (linkedRepositoryId === undefined || cachedPublicRepository.id === linkedRepositoryId)
      ? cachedPublicRepository
      : null;
  useEffect(() => {
    if (!unresolved || !visible || !probeRepoFullName) return undefined;
    if (publicAttempt === 0 && matchedCachedPublicRepository) return undefined;
    const controller = new AbortController();
    const probeKey = `${key}:${publicAttempt}`;
    void (async () => {
      try {
        const result = await probePublicRepository(probeRepoFullName, {
          bypassCache: publicAttempt > 0,
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        if (result.kind === 'rate_limit') {
          setPublicRateLimit({ key, error: result.error });
          return;
        }
        if (
          result.kind !== 'public' ||
          (linkedRepositoryId !== undefined && result.id !== linkedRepositoryId)
        ) {
          return;
        }
        setPublicRateLimit(null);
        setPublicRepository({ key, id: result.id, fullName: result.fullName });
      } finally {
        if (!controller.signal.aborted) setPublicProbeDoneKey(probeKey);
      }
    })();
    return () => controller.abort();
  }, [
    key,
    linkedRepositoryId,
    matchedCachedPublicRepository,
    probeRepoFullName,
    publicAttempt,
    unresolved,
    visible,
  ]);
  const activePublicRepository =
    publicRepository?.key === key &&
    (linkedRepositoryId === undefined || publicRepository.id === linkedRepositoryId)
      ? publicRepository
      : matchedCachedPublicRepository;
  const publicRead = Boolean(unresolved && activePublicRepository);
  const repositoryId = publicRead ? activePublicRepository!.id : linkedRepositoryId;
  const runRead = useCallback<typeof withGitHubTokenRetry>(
    async (workspace, repo, read, id) => {
      if (publicRead) return read('');
      if (!ready)
        throw new Error('GitHub repository identity is not ready; no operation was attempted.');
      try {
        return await withGitHubTokenRetry(workspace, repo, read, id);
      } catch (err) {
        if (isHostedUnlinkedTokenError(err)) {
          setHostedAccessDenied({ key, error: err });
        }
        throw err;
      }
    },
    [key, publicRead, ready]
  );
  const runOperation = useCallback<typeof withGitHubOperationTokenRetry>(
    async (workspace, repo, operation, run, id) => {
      if (operation === 'read' && publicRead) return run('');
      if (!ready)
        throw new Error('GitHub repository identity is not ready; no operation was attempted.');
      try {
        return await withGitHubOperationTokenRetry(workspace, repo, operation, run, id);
      } catch (err) {
        if (operation === 'read' && isHostedUnlinkedTokenError(err)) {
          setHostedAccessDenied({ key, error: err });
        }
        throw err;
      }
    },
    [key, publicRead, ready]
  );
  const retry = useCallback(
    async (retryPublic = true) => {
      if (retryPublic) {
        setHostedAccessDenied(null);
        setPublicRepository(null);
        setPublicRateLimit(null);
        setPublicAttempt((attempt) => attempt + 1);
      }
      if (!hasInputs || !sessionId || !isAuthenticated) return;
      try {
        await resolveLegacy({
          workspaceId: workspaceId!,
          repoFullName: requestedRepoFullName!,
          prNumber: prNumber!,
          sessionId,
        });
      } catch {
        // Keep the explanatory blocked state and its Retry control. In particular,
        // a deployment gap or network failure must never release the identity gate.
      }
    },
    [
      hasInputs,
      isAuthenticated,
      prNumber,
      requestedRepoFullName,
      resolveLegacy,
      sessionId,
      workspaceId,
    ]
  );
  const attemptedKey = useRef<string | null>(null);
  useEffect(() => {
    if (
      !visible ||
      !unresolved ||
      !hasInputs ||
      !isAuthenticated ||
      !sessionId ||
      isHostedAccessDenied ||
      attemptedKey.current === key
    )
      return;
    attemptedKey.current = key;
    void retry(false).catch(() => {});
  }, [hasInputs, isAuthenticated, isHostedAccessDenied, key, retry, sessionId, unresolved, visible]);
  const publicProbeSettled = publicRead || publicProbeDoneKey === `${key}:${publicAttempt}`;
  const error = useMemo(() => {
    if (!unresolved || publicRead) return null;
    if (visible && !publicProbeSettled) {
      return null;
    }
    if (publicRateLimit?.key === key) {
      return publicRateLimit.error;
    }
    if (isHostedAccessDenied) {
      return hostedAccessDenied.error;
    }
    if (localPublicOnlyMode) {
      return new Error(
        t(
          'sessions.prTab.publicRepositoryUnavailable',
          'Cannot load this pull request without GitHub integration. Private or unreachable repositories require a connected GitHub workspace.'
        )
      );
    }
    return new Error(
      t(
        'sessions.prTab.repositoryIdentityUnresolved',
        'Cannot verify this session’s repository identity. GitHub operations are paused. Ask a workspace administrator to check Settings > Projects > GitHub connection, the active GitHub App installation, repository access and the original PR association. Background association stops after 6 failed attempts; after fixing access, restart this machine’s Lody background agent and retry. Signing in again does not repair a missing repository link.'
      )
    );
  }, [
    hostedAccessDenied,
    isHostedAccessDenied,
    key,
    localPublicOnlyMode,
    publicProbeSettled,
    publicRateLimit,
    publicRead,
    t,
    unresolved,
    visible,
  ]);
  return {
    serverVersions,
    repositoryId,
    repoFullName: publicRead
      ? (activePublicRepository?.fullName ?? probeRepoFullName)
      : (resolvedRepoFullName ?? requestedRepoFullName),
    ready,
    readReady: ready || publicRead,
    publicRead,
    runRead,
    runOperation,
    error,
    retry,
  };
}
