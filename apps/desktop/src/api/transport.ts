import type {
  AddTaskRequest,
  AnalyzedUrlItem,
  DomainEvent,
  DownloadTask,
  Package,
  PluginResult,
  TaskId,
  WsConnectionStatus,
} from '../types/vortex';

interface TauriInternals {
  invoke: <T>(cmd: string, args?: Record<string, unknown>) => Promise<T>;
}

declare global {
  interface Window {
    __TAURI_INTERNALS__?: TauriInternals;
  }
}

const DEFAULT_API_BASE = 'http://127.0.0.1:17890';

export function isTauriEnvironment(): boolean {
  return (
    typeof window !== 'undefined' &&
    typeof window.__TAURI_INTERNALS__?.invoke === 'function'
  );
}

export function getApiBaseUrl(): string {
  const configured = import.meta.env.VITE_API_BASE;
  const base =
    typeof configured === 'string' && configured.trim().length > 0
      ? configured.trim()
      : DEFAULT_API_BASE;
  return base.replace(/\/+$/, '');
}

/** API token for the browser (non-Tauri) dev mode; the desktop app gets it over IPC. */
function getDevApiToken(): string | null {
  const configured = import.meta.env.VITE_API_TOKEN;
  return typeof configured === 'string' && configured.trim().length > 0
    ? configured.trim()
    : null;
}

interface ApiConnection {
  base_url: string;
  token: string | null;
}

/**
 * Builds the `/ws/events` URL including the API token. Browsers cannot set an
 * `Authorization` header on a WebSocket, so the daemon accepts `?token=` there.
 */
export async function getWsEventsUrl(): Promise<string> {
  let httpBase = getApiBaseUrl();
  let token = getDevApiToken();
  if (isTauriEnvironment()) {
    const conn = await tauriInvoke<ApiConnection>('get_api_connection');
    httpBase = conn.base_url.replace(/\/+$/, '');
    token = conn.token;
  }
  const wsBase = httpBase.replace(/^http/i, 'ws');
  const query = token ? `?token=${encodeURIComponent(token)}` : '';
  return `${wsBase}/ws/events${query}`;
}

async function tauriInvoke<T>(
  cmd: string,
  args?: Record<string, unknown>,
): Promise<T> {
  const internals = window.__TAURI_INTERNALS__;
  if (!internals?.invoke) {
    throw new Error('Tauri IPC is unavailable');
  }
  return internals.invoke<T>(cmd, args);
}

async function httpRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const url = `${getApiBaseUrl()}${path}`;
  const headers = new Headers(init?.headers);
  if (init?.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  const token = getDevApiToken();
  if (token && !headers.has('Authorization')) {
    headers.set('Authorization', `Bearer ${token}`);
  }

  const response = await fetch(url, {
    ...init,
    headers,
  });

  if (!response.ok) {
    const errorText = await response.text().catch(() => '');
    throw new Error(
      `HTTP ${response.status} ${response.statusText}${errorText ? `: ${errorText}` : ''}`,
    );
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  if (!text.trim()) {
    return undefined as T;
  }

  return JSON.parse(text) as T;
}

function unwrapArray<T>(raw: unknown, key: string): T[] {
  if (Array.isArray(raw)) {
    return raw as T[];
  }
  if (raw && typeof raw === 'object' && key in raw) {
    const nested = (raw as Record<string, unknown>)[key];
    if (Array.isArray(nested)) {
      return nested as T[];
    }
  }
  return [];
}

function unwrapTask(raw: unknown): DownloadTask | undefined {
  if (!raw || typeof raw !== 'object') return undefined;
  if ('task' in raw && (raw as Record<string, unknown>).task) {
    return (raw as { task: DownloadTask }).task;
  }
  if ('id' in raw && 'source_url' in raw) {
    return raw as DownloadTask;
  }
  return undefined;
}

function extractSpeedLimitBytes(raw: unknown): number | null {
  if (raw === null || raw === undefined) return null;
  if (typeof raw === 'number') return raw > 0 ? raw : null;
  if (typeof raw !== 'object') return null;

  const obj = raw as Record<string, unknown>;
  const candidate =
    obj.bytes_per_sec ??
    obj.limit_bytes_per_sec ??
    obj.max_bytes_per_sec ??
    obj.speed_limit_bytes_per_sec;

  if (typeof candidate === 'number' && Number.isFinite(candidate) && candidate > 0) {
    return candidate;
  }
  return null;
}

function normalizeAnalyzeResults(
  raw: unknown,
  inputUrls: string[],
): AnalyzedUrlItem[] {
  const list = unwrapArray<unknown>(raw, 'results');
  return list.map((entry, idx) => {
    const fallbackUrl = inputUrls[idx] ?? '';
    if (!entry || typeof entry !== 'object') {
      return {
        url: fallbackUrl,
        result: null,
        error: 'Geçersiz analiz yanıtı',
      };
    }

    const obj = entry as Record<string, unknown>;
    // Supports either `{ url, result, error }` or raw tagged `PluginResult` (`{ kind, data }`)
    if ('kind' in obj) {
      return {
        url: fallbackUrl,
        result: entry as PluginResult,
        error: null,
      };
    }

    return {
      url: typeof obj.url === 'string' ? obj.url : fallbackUrl,
      result: (obj.result as PluginResult | null | undefined) ?? null,
      error: typeof obj.error === 'string' ? obj.error : null,
    };
  });
}

export const transport = {
  async listTasks(): Promise<DownloadTask[]> {
    if (isTauriEnvironment()) {
      return tauriInvoke<DownloadTask[]>('list_tasks');
    }
    const raw = await httpRequest<unknown>('/api/tasks');
    return unwrapArray<DownloadTask>(raw, 'tasks');
  },

  async addTask(request: AddTaskRequest): Promise<DownloadTask> {
    if (isTauriEnvironment()) {
      return tauriInvoke<DownloadTask>('add_task', { request });
    }
    const raw = await httpRequest<unknown>('/api/tasks', {
      method: 'POST',
      body: JSON.stringify(request),
    });
    const task = unwrapTask(raw);
    if (!task) {
      throw new Error('Sunucudan geçerli indirme görevi yanıtı alınamadı');
    }
    return task;
  },

  async pauseTask(taskId: TaskId): Promise<DownloadTask | undefined> {
    if (isTauriEnvironment()) {
      return tauriInvoke<DownloadTask | undefined>('pause_task', { taskId });
    }
    const raw = await httpRequest<unknown>(`/api/tasks/${taskId}/pause`, {
      method: 'POST',
    });
    return unwrapTask(raw);
  },

  async resumeTask(taskId: TaskId): Promise<DownloadTask | undefined> {
    if (isTauriEnvironment()) {
      return tauriInvoke<DownloadTask | undefined>('resume_task', { taskId });
    }
    const raw = await httpRequest<unknown>(`/api/tasks/${taskId}/resume`, {
      method: 'POST',
    });
    return unwrapTask(raw);
  },

  async deleteTask(taskId: TaskId): Promise<void> {
    if (isTauriEnvironment()) {
      await tauriInvoke<void>('delete_task', { taskId });
      return;
    }
    await httpRequest<void>(`/api/tasks/${taskId}`, {
      method: 'DELETE',
    });
  },

  async listPackages(): Promise<Package[]> {
    if (isTauriEnvironment()) {
      return tauriInvoke<Package[]>('list_packages');
    }
    const raw = await httpRequest<unknown>('/api/packages');
    return unwrapArray<Package>(raw, 'packages');
  },

  async analyzeUrls(urls: string[]): Promise<AnalyzedUrlItem[]> {
    if (isTauriEnvironment()) {
      const raw = await tauriInvoke<unknown>('analyze_urls', { urls });
      return normalizeAnalyzeResults(raw, urls);
    }
    const raw = await httpRequest<unknown>('/api/linkgrabber/analyze', {
      method: 'POST',
      body: JSON.stringify({ urls }),
    });
    return normalizeAnalyzeResults(raw, urls);
  },

  async getSpeedLimit(): Promise<number | null> {
    if (isTauriEnvironment()) {
      const raw = await tauriInvoke<unknown>('get_speed_limit');
      return extractSpeedLimitBytes(raw);
    }
    const raw = await httpRequest<unknown>('/api/settings/speed-limit');
    return extractSpeedLimitBytes(raw);
  },

  async setSpeedLimit(bytesPerSec: number | null): Promise<number | null> {
    const normalized =
      bytesPerSec !== null && Number.isFinite(bytesPerSec) && bytesPerSec > 0
        ? Math.round(bytesPerSec)
        : null;

    if (isTauriEnvironment()) {
      const raw = await tauriInvoke<unknown>('set_speed_limit', {
        bytesPerSec: normalized,
      });
      return extractSpeedLimitBytes(raw);
    }

    const raw = await httpRequest<unknown>('/api/settings/speed-limit', {
      method: 'PUT',
      body: JSON.stringify({
        bytes_per_sec: normalized,
      }),
    });
    return raw === undefined ? normalized : extractSpeedLimitBytes(raw);
  },
};

export interface EventsSocketHandle {
  close: () => void;
}

/**
 * Opens a resilient WebSocket connection to `/ws/events` with exponential backoff auto-reconnect.
 */
export function connectEventsSocket(
  onEvent: (event: DomainEvent) => void,
  onStatusChange: (status: WsConnectionStatus) => void,
): EventsSocketHandle {
  let closedByCaller = false;
  let socket: WebSocket | null = null;
  let reconnectTimer: number | null = null;
  let attempt = 0;

  const scheduleReconnect = () => {
    if (closedByCaller || reconnectTimer !== null) return;
    const delayMs = Math.min(10_000, 1_000 * Math.pow(2, attempt));
    attempt = Math.min(attempt + 1, 4);
    reconnectTimer = window.setTimeout(() => {
      reconnectTimer = null;
      void connect();
    }, delayMs);
  };

  const connect = async () => {
    if (closedByCaller) return;
    onStatusChange('connecting');

    try {
      const url = await getWsEventsUrl();
      if (closedByCaller) return;
      const ws = new WebSocket(url);
      socket = ws;

      ws.onopen = () => {
        if (closedByCaller) {
          ws.close();
          return;
        }
        attempt = 0;
        onStatusChange('connected');
      };

      ws.onmessage = (msg) => {
        if (typeof msg.data !== 'string') return;
        try {
          const parsed = JSON.parse(msg.data) as DomainEvent;
          if (parsed && typeof parsed === 'object' && 'event' in parsed) {
            onEvent(parsed);
          }
        } catch {
          // Ignore malformed keep-alive or non-JSON frames
        }
      };

      ws.onerror = () => {
        if (!closedByCaller) {
          onStatusChange('error');
        }
      };

      ws.onclose = () => {
        if (socket === ws) {
          socket = null;
        }
        if (!closedByCaller) {
          onStatusChange('disconnected');
          scheduleReconnect();
        }
      };
    } catch {
      onStatusChange('error');
      scheduleReconnect();
    }
  };

  void connect();

  return {
    close: () => {
      closedByCaller = true;
      if (reconnectTimer !== null) {
        window.clearTimeout(reconnectTimer);
        reconnectTimer = null;
      }
      if (socket) {
        socket.close();
        socket = null;
      }
      onStatusChange('disconnected');
    },
  };
}
