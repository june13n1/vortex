import { useCallback, useSyncExternalStore } from 'react';
import {
  connectEventsSocket,
  transport,
  type EventsSocketHandle,
} from '../api/transport';
import type {
  AnalyzedUrlItem,
  DomainEvent,
  DownloadTask,
  LinkGrabberItem,
  TaskId,
  WsConnectionStatus,
} from '../types/vortex';
import {
  canPauseStatus,
  canResumeStatus,
  extractUrlsFromText,
  isActiveStatus,
} from '../utils/format';

export interface StoreStatsSnapshot {
  totalSpeedBps: number;
  activeCount: number;
  downloadingCount: number;
  pausedCount: number;
  completedCount: number;
  totalCount: number;
  totalDownloadedBytes: number;
  totalPlannedBytes: number;
  remainingBytes: number;
  wsStatus: WsConnectionStatus;
  speedLimitBps: number | null;
}

export interface SpeedSample {
  ts: number;
  speedBps: number;
}

export interface SpeedHistorySnapshot {
  samples: SpeedSample[];
  peakSpeedBps: number;
  avgSpeedBps: number;
  sessionDownloadedBytes: number;
}

export interface LinkGrabberSnapshot {
  items: LinkGrabberItem[];
  analyzing: boolean;
  error: string | null;
}

export interface UiNoticeSnapshot {
  loadingTasks: boolean;
  error: string | null;
}

export interface AppPreferences {
  defaultDestDir: string;
  maxConcurrencyUi: number;
  defaultThreadsUi: number;
  clipboardMonitor: boolean;
  autoExtract: boolean;
  verifySha256: boolean;
}

const PREFS_STORAGE_KEY = 'vortexdl.preferences.v1';

const DEFAULT_PREFS: AppPreferences = {
  defaultDestDir: '',
  maxConcurrencyUi: 4,
  defaultThreadsUi: 8,
  clipboardMonitor: true,
  autoExtract: true,
  verifySha256: true,
};

function loadPreferences(): AppPreferences {
  try {
    const raw = localStorage.getItem(PREFS_STORAGE_KEY);
    if (!raw) return DEFAULT_PREFS;
    const parsed = JSON.parse(raw) as Partial<AppPreferences>;
    const rawDest =
      typeof parsed.defaultDestDir === 'string'
        ? parsed.defaultDestDir.trim()
        : '';
    const migratedDest =
      rawDest.toLowerCase() === 'downloads' ||
      rawDest.toLowerCase() === './downloads'
        ? ''
        : rawDest;
    return {
      defaultDestDir: migratedDest,
      maxConcurrencyUi:
        typeof parsed.maxConcurrencyUi === 'number' && parsed.maxConcurrencyUi > 0
          ? parsed.maxConcurrencyUi
          : DEFAULT_PREFS.maxConcurrencyUi,
      defaultThreadsUi:
        typeof parsed.defaultThreadsUi === 'number' && parsed.defaultThreadsUi > 0
          ? parsed.defaultThreadsUi
          : DEFAULT_PREFS.defaultThreadsUi,
      clipboardMonitor:
        typeof parsed.clipboardMonitor === 'boolean'
          ? parsed.clipboardMonitor
          : DEFAULT_PREFS.clipboardMonitor,
      autoExtract:
        typeof parsed.autoExtract === 'boolean'
          ? parsed.autoExtract
          : DEFAULT_PREFS.autoExtract,
      verifySha256:
        typeof parsed.verifySha256 === 'boolean'
          ? parsed.verifySha256
          : DEFAULT_PREFS.verifySha256,
    };
  } catch {
    return DEFAULT_PREFS;
  }
}

type Listener = () => void;

const MAX_SPEED_SAMPLES = 180;

/**
 * Normalized external store engineered for zero-unnecessary-rerender updates.
 *
 * High-frequency `task_progress` WebSocket frames notify ONLY the matching
 * `taskId` row subscribers (`useTask`, `useTaskSpeed`) and aggregated telemetry
 * (`useStoreStats`, `useSpeedHistory`). Sibling rows and `taskIds` stay untouched.
 */
class DownloadStore {
  private tasksById = new Map<TaskId, DownloadTask>();
  private taskIds: TaskId[] = [];
  private tasksListSnapshot: DownloadTask[] = [];
  private speedsById = new Map<TaskId, number>();

  private wsStatus: WsConnectionStatus = 'disconnected';
  private speedLimitBps: number | null = null;

  private linkGrabberItems: LinkGrabberItem[] = [];
  private analyzing = false;
  private analyzeError: string | null = null;

  private loadingTasks = false;
  private preferences: AppPreferences = loadPreferences();

  private speedSamples: SpeedSample[] = [];
  private peakSpeedBps = 0;
  private lastSampledTotalBytes = 0;
  private sessionDownloadedBytes = 0;
  private sampleTimer: number | null = null;

  private taskListeners = new Map<TaskId, Set<Listener>>();
  private speedListeners = new Map<TaskId, Set<Listener>>();
  private taskIdsListeners = new Set<Listener>();
  private tasksListListeners = new Set<Listener>();
  private statsListeners = new Set<Listener>();
  private speedHistoryListeners = new Set<Listener>();
  private linkGrabberListeners = new Set<Listener>();
  private noticeListeners = new Set<Listener>();
  private prefsListeners = new Set<Listener>();

  private statsSnapshot: StoreStatsSnapshot = {
    totalSpeedBps: 0,
    activeCount: 0,
    downloadingCount: 0,
    pausedCount: 0,
    completedCount: 0,
    totalCount: 0,
    totalDownloadedBytes: 0,
    totalPlannedBytes: 0,
    remainingBytes: 0,
    wsStatus: 'disconnected',
    speedLimitBps: null,
  };

  private speedHistorySnapshot: SpeedHistorySnapshot = {
    samples: [],
    peakSpeedBps: 0,
    avgSpeedBps: 0,
    sessionDownloadedBytes: 0,
  };

  private linkGrabberSnapshot: LinkGrabberSnapshot = {
    items: [],
    analyzing: false,
    error: null,
  };

  private noticeSnapshot: UiNoticeSnapshot = {
    loadingTasks: false,
    error: null,
  };

  private socketHandle: EventsSocketHandle | null = null;
  private initialized = false;
  private refreshPromise: Promise<void> | null = null;

  // --- Initialization & Lifecycle ---

  init(): () => void {
    if (!this.initialized) {
      this.initialized = true;
      void this.refreshAll();
      this.socketHandle = connectEventsSocket(
        (event) => this.handleDomainEvent(event),
        (status) => this.setWsStatus(status),
      );
      this.sampleTimer = window.setInterval(() => {
        this.recordSpeedSample();
      }, 1000);
    }

    return () => {
      // Keep store alive during view switches; explicit teardown available via dispose()
    };
  }

  dispose(): void {
    this.socketHandle?.close();
    this.socketHandle = null;
    if (this.sampleTimer !== null) {
      window.clearInterval(this.sampleTimer);
      this.sampleTimer = null;
    }
    this.initialized = false;
  }

  async refreshAll(): Promise<void> {
    await Promise.all([this.refreshTasks(), this.refreshSpeedLimit()]);
  }

  async refreshTasks(): Promise<void> {
    if (this.refreshPromise) {
      return this.refreshPromise;
    }

    this.setNotice({ loadingTasks: true, error: null });

    this.refreshPromise = (async () => {
      try {
        const tasks = await transport.listTasks();
        this.replaceTasks(tasks);
        this.setNotice({ loadingTasks: false, error: null });
      } catch (err) {
        const message =
          err instanceof Error ? err.message : 'Görevler yüklenemedi';
        this.setNotice({ loadingTasks: false, error: message });
      } finally {
        this.refreshPromise = null;
      }
    })();

    return this.refreshPromise;
  }

  async refreshSpeedLimit(): Promise<void> {
    try {
      const limit = await transport.getSpeedLimit();
      if (this.speedLimitBps !== limit) {
        this.speedLimitBps = limit;
        this.recomputeStats();
      }
    } catch {
      // Daemon may not be running yet; keep default null until connected
    }
  }

  // --- Subscriptions ---

  subscribeTaskIds = (listener: Listener): (() => void) => {
    this.taskIdsListeners.add(listener);
    return () => {
      this.taskIdsListeners.delete(listener);
    };
  };

  subscribeTasksList = (listener: Listener): (() => void) => {
    this.tasksListListeners.add(listener);
    return () => {
      this.tasksListListeners.delete(listener);
    };
  };

  subscribeTask = (taskId: TaskId, listener: Listener): (() => void) => {
    let set = this.taskListeners.get(taskId);
    if (!set) {
      set = new Set();
      this.taskListeners.set(taskId, set);
    }
    set.add(listener);
    return () => {
      const current = this.taskListeners.get(taskId);
      if (!current) return;
      current.delete(listener);
      if (current.size === 0) {
        this.taskListeners.delete(taskId);
      }
    };
  };

  subscribeSpeed = (taskId: TaskId, listener: Listener): (() => void) => {
    let set = this.speedListeners.get(taskId);
    if (!set) {
      set = new Set();
      this.speedListeners.set(taskId, set);
    }
    set.add(listener);
    return () => {
      const current = this.speedListeners.get(taskId);
      if (!current) return;
      current.delete(listener);
      if (current.size === 0) {
        this.speedListeners.delete(taskId);
      }
    };
  };

  subscribeStats = (listener: Listener): (() => void) => {
    this.statsListeners.add(listener);
    return () => {
      this.statsListeners.delete(listener);
    };
  };

  subscribeSpeedHistory = (listener: Listener): (() => void) => {
    this.speedHistoryListeners.add(listener);
    return () => {
      this.speedHistoryListeners.delete(listener);
    };
  };

  subscribeLinkGrabber = (listener: Listener): (() => void) => {
    this.linkGrabberListeners.add(listener);
    return () => {
      this.linkGrabberListeners.delete(listener);
    };
  };

  subscribeNotice = (listener: Listener): (() => void) => {
    this.noticeListeners.add(listener);
    return () => {
      this.noticeListeners.delete(listener);
    };
  };

  subscribePreferences = (listener: Listener): (() => void) => {
    this.prefsListeners.add(listener);
    return () => {
      this.prefsListeners.delete(listener);
    };
  };

  // --- Snapshots ---

  getTaskIds = (): TaskId[] => this.taskIds;

  getTasksList = (): DownloadTask[] => this.tasksListSnapshot;

  getTask = (taskId: TaskId): DownloadTask | undefined =>
    this.tasksById.get(taskId);

  getTaskSpeed = (taskId: TaskId): number =>
    this.speedsById.get(taskId) ?? 0;

  getStats = (): StoreStatsSnapshot => this.statsSnapshot;

  getSpeedHistory = (): SpeedHistorySnapshot => this.speedHistorySnapshot;

  getLinkGrabber = (): LinkGrabberSnapshot => this.linkGrabberSnapshot;

  getNotice = (): UiNoticeSnapshot => this.noticeSnapshot;

  getPreferences = (): AppPreferences => this.preferences;

  getActiveHostSpeeds(): Array<{ host: string; speedBps: number; status: string }> {
    const byHost = new Map<string, { speedBps: number; status: string }>();
    for (const task of this.tasksById.values()) {
      let host = task.source_url;
      try {
        host = new URL(task.source_url).hostname || task.source_url;
      } catch {
        // Keep raw URL
      }
      const speed =
        task.state.status === 'downloading'
          ? (this.speedsById.get(task.id) ?? 0)
          : 0;
      const prev = byHost.get(host);
      byHost.set(host, {
        speedBps: (prev?.speedBps ?? 0) + speed,
        status:
          task.state.status === 'downloading'
            ? 'downloading'
            : (prev?.status ?? task.state.status),
      });
    }
    return Array.from(byHost.entries())
      .map(([host, info]) => ({ host, ...info }))
      .sort((a, b) => b.speedBps - a.speedBps)
      .slice(0, 6);
  }

  // --- Preferences ---

  updatePreferences(patch: Partial<AppPreferences>): void {
    this.preferences = { ...this.preferences, ...patch };
    try {
      localStorage.setItem(PREFS_STORAGE_KEY, JSON.stringify(this.preferences));
    } catch {
      // Ignore private browsing quota errors
    }
    for (const listener of this.prefsListeners) {
      listener();
    }
  }

  // --- Mutations / Actions ---

  async addTask(
    url: string,
    destinationDir?: string,
    fileName?: string,
  ): Promise<DownloadTask> {
    const trimmedUrl = url.trim();
    const trimmedDest = (destinationDir ?? this.preferences.defaultDestDir).trim();
    const effectiveDest =
      trimmedDest &&
      trimmedDest.toLowerCase() !== 'downloads' &&
      trimmedDest.toLowerCase() !== './downloads'
        ? trimmedDest
        : undefined;
    const trimmedName = fileName?.trim();
    const task = await transport.addTask({
      url: trimmedUrl,
      destination_dir: effectiveDest,
      file_name: trimmedName ? trimmedName : undefined,
    });
    this.upsertTask(task, true);
    this.setNotice({ loadingTasks: this.loadingTasks, error: null });
    return task;
  }

  async pauseTask(taskId: TaskId): Promise<void> {
    try {
      const updated = await transport.pauseTask(taskId);
      if (updated) {
        this.upsertTask(updated, false);
      } else {
        const existing = this.tasksById.get(taskId);
        if (existing) {
          this.upsertTask({ ...existing, state: { status: 'paused' } }, false);
        }
      }
      this.speedsById.set(taskId, 0);
      this.notifySpeed(taskId);
      this.recomputeStats();
    } catch (err) {
      this.setNotice({
        loadingTasks: this.loadingTasks,
        error: err instanceof Error ? err.message : 'Görev duraklatılamadı',
      });
    }
  }

  async resumeTask(taskId: TaskId): Promise<void> {
    try {
      const updated = await transport.resumeTask(taskId);
      if (updated) {
        this.upsertTask(updated, false);
      } else {
        const existing = this.tasksById.get(taskId);
        if (existing) {
          this.upsertTask({ ...existing, state: { status: 'queued' } }, false);
        }
      }
      this.recomputeStats();
    } catch (err) {
      this.setNotice({
        loadingTasks: this.loadingTasks,
        error:
          err instanceof Error ? err.message : 'Görev devam ettirilemedi',
      });
    }
  }

  async pauseAll(): Promise<void> {
    const targets = Array.from(this.tasksById.values())
      .filter((t) => canPauseStatus(t.state.status))
      .map((t) => t.id);
    await Promise.all(targets.map((id) => this.pauseTask(id)));
  }

  async resumeAll(): Promise<void> {
    const targets = Array.from(this.tasksById.values())
      .filter((t) => canResumeStatus(t.state.status))
      .map((t) => t.id);
    await Promise.all(targets.map((id) => this.resumeTask(id)));
  }

  async deleteTask(taskId: TaskId): Promise<void> {
    try {
      await transport.deleteTask(taskId);
      this.removeTask(taskId);
    } catch (err) {
      this.setNotice({
        loadingTasks: this.loadingTasks,
        error: err instanceof Error ? err.message : 'Görev silinemedi',
      });
    }
  }

  async clearCompleted(): Promise<void> {
    const targets = Array.from(this.tasksById.values())
      .filter(
        (t) =>
          t.state.status === 'completed' || t.state.status === 'cancelled',
      )
      .map((t) => t.id);
    await Promise.all(targets.map((id) => this.deleteTask(id)));
  }

  async setSpeedLimit(bytesPerSec: number | null): Promise<void> {
    try {
      const saved = await transport.setSpeedLimit(bytesPerSec);
      this.speedLimitBps = saved;
      this.recomputeStats();
      this.setNotice({ loadingTasks: this.loadingTasks, error: null });
    } catch (err) {
      this.setNotice({
        loadingTasks: this.loadingTasks,
        error:
          err instanceof Error ? err.message : 'Hız limiti güncellenemedi',
      });
    }
  }

  // --- LinkGrabber Actions ---

  async analyzeUrls(rawText: string): Promise<void> {
    const urls = extractUrlsFromText(rawText);

    if (urls.length === 0) {
      this.updateLinkGrabber({
        items: this.linkGrabberItems,
        analyzing: false,
        error: 'Lütfen analiz etmek için en az bir URL girin.',
      });
      return;
    }

    this.updateLinkGrabber({
      items: this.linkGrabberItems,
      analyzing: true,
      error: null,
    });

    try {
      const analyzed: AnalyzedUrlItem[] = await transport.analyzeUrls(urls);
      const nextItems: LinkGrabberItem[] = analyzed.map((entry, idx) => {
        const selectable =
          !entry.error &&
          entry.result?.kind !== 'unavailable' &&
          entry.result?.kind !== 'requires_auth' &&
          entry.result?.kind !== 'captcha_required';
        return {
          id: `${Date.now()}-${idx}-${entry.url}`,
          url: entry.url,
          selected: selectable,
          added: false,
          result: entry.result ?? null,
          error: entry.error ?? null,
        };
      });

      this.updateLinkGrabber({
        items: nextItems,
        analyzing: false,
        error: null,
      });
    } catch (err) {
      this.updateLinkGrabber({
        items: this.linkGrabberItems,
        analyzing: false,
        error:
          err instanceof Error ? err.message : 'URL analizi başarısız oldu',
      });
    }
  }

  toggleLinkGrabberItem(itemId: string): void {
    const next = this.linkGrabberItems.map((item) =>
      item.id === itemId ? { ...item, selected: !item.selected } : item,
    );
    this.updateLinkGrabber({
      items: next,
      analyzing: this.analyzing,
      error: this.analyzeError,
    });
  }

  setAllLinkGrabberSelected(selected: boolean): void {
    const next = this.linkGrabberItems.map((item) =>
      item.added ? item : { ...item, selected },
    );
    this.updateLinkGrabber({
      items: next,
      analyzing: this.analyzing,
      error: this.analyzeError,
    });
  }

  clearLinkGrabber(): void {
    this.updateLinkGrabber({
      items: [],
      analyzing: false,
      error: null,
    });
  }

  async addSelectedLinkGrabberItems(destinationDir?: string): Promise<number> {
    const selectedItems = this.linkGrabberItems.filter(
      (item) => item.selected && !item.added,
    );
    if (selectedItems.length === 0) return 0;

    let addedCount = 0;
    const addedIds = new Set<string>();
    const failures: string[] = [];

    for (const item of selectedItems) {
      const targetUrls =
        item.result?.kind === 'link_collection'
          ? item.result.data.urls
          : item.result?.kind === 'direct_download'
            ? [item.result.data.direct_url]
            : [item.url];

      try {
        for (const targetUrl of targetUrls) {
          await this.addTask(targetUrl, destinationDir);
          addedCount += 1;
        }
        addedIds.add(item.id);
      } catch (err) {
        failures.push(
          `${item.url}: ${err instanceof Error ? err.message : 'eklenemedi'}`,
        );
      }
    }

    const nextItems = this.linkGrabberItems.map((item) =>
      addedIds.has(item.id)
        ? { ...item, added: true, selected: false }
        : item,
    );

    this.updateLinkGrabber({
      items: nextItems,
      analyzing: false,
      error: failures.length > 0 ? failures.join(' | ') : null,
    });

    return addedCount;
  }

  clearError(): void {
    this.setNotice({ loadingTasks: this.loadingTasks, error: null });
  }

  // --- WebSocket Event Reducer ---

  private handleDomainEvent(event: DomainEvent): void {
    switch (event.event) {
      case 'task_progress': {
        const { task_id, downloaded_bytes, total_bytes, speed_bytes_per_sec } =
          event.payload;
        const existing = this.tasksById.get(task_id);
        if (!existing) {
          void this.refreshTasks();
          return;
        }
        const nextTotal = total_bytes ?? existing.total_bytes;
        if (
          existing.downloaded_bytes !== downloaded_bytes ||
          existing.total_bytes !== nextTotal
        ) {
          const delta = Math.max(0, downloaded_bytes - existing.downloaded_bytes);
          this.sessionDownloadedBytes += delta;
          this.tasksById.set(task_id, {
            ...existing,
            downloaded_bytes,
            total_bytes: nextTotal,
          });
          this.notifyTask(task_id);
        }

        const prevSpeed = this.speedsById.get(task_id) ?? 0;
        if (prevSpeed !== speed_bytes_per_sec) {
          this.speedsById.set(task_id, speed_bytes_per_sec);
          this.notifySpeed(task_id);
        }
        this.recomputeStats();
        break;
      }

      case 'task_state_changed': {
        const { task_id, current } = event.payload;
        const existing = this.tasksById.get(task_id);
        if (!existing) {
          void this.refreshTasks();
          return;
        }
        this.tasksById.set(task_id, {
          ...existing,
          state: current,
        });
        if (current.status !== 'downloading') {
          if ((this.speedsById.get(task_id) ?? 0) !== 0) {
            this.speedsById.set(task_id, 0);
            this.notifySpeed(task_id);
          }
        }
        this.notifyTask(task_id);
        this.rebuildTasksListSnapshot();
        this.recomputeStats();
        if (
          existing.total_bytes === null ||
          current.status === 'downloading' ||
          current.status === 'completed' ||
          current.status === 'failed'
        ) {
          void this.refreshTasks();
        }
        break;
      }

      case 'chunk_updated': {
        const { task_id, chunk } = event.payload;
        const existing = this.tasksById.get(task_id);
        if (!existing) return;
        const idx = existing.chunks.findIndex((c) => c.index === chunk.index);
        const nextChunks =
          idx >= 0
            ? existing.chunks.map((c, i) => (i === idx ? chunk : c))
            : [...existing.chunks, chunk];
        this.tasksById.set(task_id, {
          ...existing,
          chunks: nextChunks,
        });
        this.notifyTask(task_id);
        break;
      }

      case 'task_added': {
        if (!this.tasksById.has(event.payload.task_id)) {
          void this.refreshTasks();
        }
        break;
      }

      case 'task_removed': {
        this.removeTask(event.payload.task_id);
        break;
      }

      default:
        break;
    }
  }

  // --- Internal State Helpers ---

  private replaceTasks(tasks: DownloadTask[]): void {
    const nextMap = new Map<TaskId, DownloadTask>();
    const nextIds: TaskId[] = [];

    const sorted = [...tasks].sort((a, b) =>
      b.created_at.localeCompare(a.created_at),
    );

    let totalBytes = 0;
    for (const task of sorted) {
      nextMap.set(task.id, task);
      nextIds.push(task.id);
      totalBytes += task.downloaded_bytes;
      if (task.state.status !== 'downloading') {
        this.speedsById.set(task.id, 0);
      }
    }

    if (this.lastSampledTotalBytes === 0 && totalBytes > 0) {
      this.lastSampledTotalBytes = totalBytes;
    }

    for (const key of Array.from(this.speedsById.keys())) {
      if (!nextMap.has(key)) {
        this.speedsById.delete(key);
      }
    }

    const idsChanged =
      nextIds.length !== this.taskIds.length ||
      nextIds.some((id, idx) => id !== this.taskIds[idx]);

    this.tasksById = nextMap;

    if (idsChanged) {
      this.taskIds = nextIds;
      this.notifyTaskIds();
    }

    this.rebuildTasksListSnapshot();

    for (const id of nextIds) {
      this.notifyTask(id);
      this.notifySpeed(id);
    }

    this.recomputeStats();
  }

  private upsertTask(task: DownloadTask, prependIfNew: boolean): void {
    const isNew = !this.tasksById.has(task.id);
    this.tasksById.set(task.id, task);

    if (task.state.status !== 'downloading') {
      this.speedsById.set(task.id, 0);
      this.notifySpeed(task.id);
    }

    if (isNew) {
      this.taskIds = prependIfNew
        ? [task.id, ...this.taskIds]
        : [...this.taskIds, task.id];
      this.notifyTaskIds();
    }

    this.rebuildTasksListSnapshot();
    this.notifyTask(task.id);
    this.recomputeStats();
  }

  private removeTask(taskId: TaskId): void {
    if (!this.tasksById.has(taskId)) return;
    this.tasksById.delete(taskId);
    this.speedsById.delete(taskId);
    this.taskIds = this.taskIds.filter((id) => id !== taskId);
    this.rebuildTasksListSnapshot();
    this.notifyTask(taskId);
    this.notifySpeed(taskId);
    this.notifyTaskIds();
    this.recomputeStats();
  }

  private rebuildTasksListSnapshot(): void {
    const list: DownloadTask[] = [];
    for (const id of this.taskIds) {
      const t = this.tasksById.get(id);
      if (t) list.push(t);
    }
    this.tasksListSnapshot = list;
    for (const listener of this.tasksListListeners) {
      listener();
    }
  }

  private setWsStatus(status: WsConnectionStatus): void {
    if (this.wsStatus === status) return;
    this.wsStatus = status;
    if (status === 'connected') {
      void this.refreshAll();
    }
    this.recomputeStats();
  }

  private recordSpeedSample(): void {
    const currentSpeed = this.statsSnapshot.totalSpeedBps;
    if (currentSpeed > this.peakSpeedBps) {
      this.peakSpeedBps = currentSpeed;
    }

    const nextSamples = [
      ...this.speedSamples,
      { ts: Date.now(), speedBps: currentSpeed },
    ];
    if (nextSamples.length > MAX_SPEED_SAMPLES) {
      nextSamples.splice(0, nextSamples.length - MAX_SPEED_SAMPLES);
    }
    this.speedSamples = nextSamples;

    const nonZero = nextSamples.filter((s) => s.speedBps > 0);
    const pool = nonZero.length > 0 ? nonZero : nextSamples;
    const avgSpeedBps =
      pool.length > 0
        ? pool.reduce((acc, s) => acc + s.speedBps, 0) / pool.length
        : 0;

    this.speedHistorySnapshot = {
      samples: nextSamples,
      peakSpeedBps: this.peakSpeedBps,
      avgSpeedBps,
      sessionDownloadedBytes: this.sessionDownloadedBytes,
    };

    for (const listener of this.speedHistoryListeners) {
      listener();
    }
  }

  private recomputeStats(): void {
    let totalSpeedBps = 0;
    let activeCount = 0;
    let downloadingCount = 0;
    let pausedCount = 0;
    let completedCount = 0;
    let totalDownloadedBytes = 0;
    let totalPlannedBytes = 0;
    let remainingBytes = 0;

    for (const task of this.tasksById.values()) {
      const status = task.state.status;
      if (isActiveStatus(status)) {
        activeCount += 1;
      }
      if (status === 'downloading') {
        downloadingCount += 1;
        totalSpeedBps += this.speedsById.get(task.id) ?? 0;
      } else if (status === 'paused') {
        pausedCount += 1;
      } else if (status === 'completed') {
        completedCount += 1;
      }

      if (isActiveStatus(status) || status === 'paused') {
        totalDownloadedBytes += task.downloaded_bytes;
        if (task.total_bytes !== null && task.total_bytes > 0) {
          totalPlannedBytes += task.total_bytes;
          remainingBytes += Math.max(0, task.total_bytes - task.downloaded_bytes);
        }
      }
    }

    if (totalSpeedBps > this.peakSpeedBps) {
      this.peakSpeedBps = totalSpeedBps;
    }

    const totalCount = this.taskIds.length;
    const prev = this.statsSnapshot;
    if (
      prev.totalSpeedBps === totalSpeedBps &&
      prev.activeCount === activeCount &&
      prev.downloadingCount === downloadingCount &&
      prev.pausedCount === pausedCount &&
      prev.completedCount === completedCount &&
      prev.totalCount === totalCount &&
      prev.totalDownloadedBytes === totalDownloadedBytes &&
      prev.totalPlannedBytes === totalPlannedBytes &&
      prev.remainingBytes === remainingBytes &&
      prev.wsStatus === this.wsStatus &&
      prev.speedLimitBps === this.speedLimitBps
    ) {
      return;
    }

    this.statsSnapshot = {
      totalSpeedBps,
      activeCount,
      downloadingCount,
      pausedCount,
      completedCount,
      totalCount,
      totalDownloadedBytes,
      totalPlannedBytes,
      remainingBytes,
      wsStatus: this.wsStatus,
      speedLimitBps: this.speedLimitBps,
    };

    for (const listener of this.statsListeners) {
      listener();
    }
  }

  private updateLinkGrabber(next: LinkGrabberSnapshot): void {
    this.linkGrabberItems = next.items;
    this.analyzing = next.analyzing;
    this.analyzeError = next.error;
    this.linkGrabberSnapshot = next;
    for (const listener of this.linkGrabberListeners) {
      listener();
    }
  }

  private setNotice(next: UiNoticeSnapshot): void {
    const prev = this.noticeSnapshot;
    if (prev.loadingTasks === next.loadingTasks && prev.error === next.error) {
      return;
    }
    this.loadingTasks = next.loadingTasks;
    this.noticeSnapshot = next;
    for (const listener of this.noticeListeners) {
      listener();
    }
  }

  private notifyTask(taskId: TaskId): void {
    const listeners = this.taskListeners.get(taskId);
    if (!listeners) return;
    for (const listener of listeners) {
      listener();
    }
  }

  private notifySpeed(taskId: TaskId): void {
    const listeners = this.speedListeners.get(taskId);
    if (!listeners) return;
    for (const listener of listeners) {
      listener();
    }
  }

  private notifyTaskIds(): void {
    for (const listener of this.taskIdsListeners) {
      listener();
    }
  }
}

export const downloadStore = new DownloadStore();

// --- React Hooks ---

export function useTaskIds(): TaskId[] {
  return useSyncExternalStore(
    downloadStore.subscribeTaskIds,
    downloadStore.getTaskIds,
  );
}

export function useAllTasks(): DownloadTask[] {
  return useSyncExternalStore(
    downloadStore.subscribeTasksList,
    downloadStore.getTasksList,
  );
}

export function useTask(taskId: TaskId): DownloadTask | undefined {
  const subscribe = useCallback(
    (listener: Listener) => downloadStore.subscribeTask(taskId, listener),
    [taskId],
  );
  const getSnapshot = useCallback(
    () => downloadStore.getTask(taskId),
    [taskId],
  );
  return useSyncExternalStore(subscribe, getSnapshot);
}

export function useTaskSpeed(taskId: TaskId): number {
  const subscribe = useCallback(
    (listener: Listener) => downloadStore.subscribeSpeed(taskId, listener),
    [taskId],
  );
  const getSnapshot = useCallback(
    () => downloadStore.getTaskSpeed(taskId),
    [taskId],
  );
  return useSyncExternalStore(subscribe, getSnapshot);
}

export function useStoreStats(): StoreStatsSnapshot {
  return useSyncExternalStore(
    downloadStore.subscribeStats,
    downloadStore.getStats,
  );
}

export function useSpeedHistory(): SpeedHistorySnapshot {
  return useSyncExternalStore(
    downloadStore.subscribeSpeedHistory,
    downloadStore.getSpeedHistory,
  );
}

export function useLinkGrabber(): LinkGrabberSnapshot {
  return useSyncExternalStore(
    downloadStore.subscribeLinkGrabber,
    downloadStore.getLinkGrabber,
  );
}

export function useUiNotice(): UiNoticeSnapshot {
  return useSyncExternalStore(
    downloadStore.subscribeNotice,
    downloadStore.getNotice,
  );
}

export function useAppPreferences(): AppPreferences {
  return useSyncExternalStore(
    downloadStore.subscribePreferences,
    downloadStore.getPreferences,
  );
}
