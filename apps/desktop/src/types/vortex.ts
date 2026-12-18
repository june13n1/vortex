/**
 * TypeScript domain models mirroring `crates/core/src/models.rs` serde tags.
 */

export type TaskId = string;
export type PackageId = string;

export type TaskState =
  | { status: 'pending' }
  | { status: 'resolving' }
  | { status: 'queued' }
  | { status: 'downloading' }
  | { status: 'paused' }
  | { status: 'verifying' }
  | { status: 'extracting' }
  | { status: 'completed' }
  | { status: 'failed'; detail: { reason: string } }
  | { status: 'cancelled' };

export type TaskStatusKey = TaskState['status'];

export interface ChunkInfo {
  index: number;
  start_byte: number;
  end_byte: number;
  downloaded_bytes: number;
  completed: boolean;
  etag: string | null;
}

export interface DownloadTask {
  id: TaskId;
  package_id: PackageId | null;
  source_url: string;
  resolved_url: string | null;
  file_name: string;
  destination_dir: string;
  total_bytes: number | null;
  downloaded_bytes: number;
  state: TaskState;
  chunks: ChunkInfo[];
  headers: Record<string, string>;
  checksum: string | null;
  priority: number;
  max_retries: number;
  retry_count: number;
  plugin_id: string | null;
  created_at: string;
  updated_at: string;
}

export interface Package {
  id: PackageId;
  name: string;
  destination_dir: string;
  task_ids: TaskId[];
  auto_extract: boolean;
  extract_password: string | null;
  comment: string | null;
  created_at: string;
  updated_at: string;
}

export interface ResolvedFile {
  direct_url: string;
  file_name: string | null;
  file_size: number | null;
  headers: Record<string, string>;
  checksum: string | null;
  resumable: boolean;
  max_connections: number | null;
}

export type PluginResult =
  | { kind: 'direct_download'; data: ResolvedFile }
  | {
      kind: 'link_collection';
      data: { package_name: string | null; urls: string[] };
    }
  | {
      kind: 'wait_required';
      data: { wait_seconds: number; reason: string | null };
    }
  | { kind: 'requires_auth'; data: { provider: string } }
  | {
      kind: 'captcha_required';
      data: { challenge_type: string; payload: unknown };
    }
  | { kind: 'unavailable'; data: { reason: string } };

export type DomainEvent =
  | {
      event: 'task_added';
      payload: { task_id: TaskId; package_id: PackageId | null };
    }
  | {
      event: 'task_state_changed';
      payload: { task_id: TaskId; previous: TaskState; current: TaskState };
    }
  | {
      event: 'task_progress';
      payload: {
        task_id: TaskId;
        downloaded_bytes: number;
        total_bytes: number | null;
        speed_bytes_per_sec: number;
      };
    }
  | {
      event: 'chunk_updated';
      payload: { task_id: TaskId; chunk: ChunkInfo };
    }
  | { event: 'task_removed'; payload: { task_id: TaskId } }
  | { event: 'package_updated'; payload: { package_id: PackageId } }
  | {
      event: 'extraction_started';
      payload: { package_id: PackageId; archive_path: string };
    }
  | {
      event: 'extraction_completed';
      payload: { package_id: PackageId; extracted_files: string[] };
    }
  | {
      event: 'extraction_failed';
      payload: { package_id: PackageId; reason: string };
    }
  | {
      event: 'plugin_event';
      payload: { plugin_id: string; message: string };
    };

export interface AddTaskRequest {
  url: string;
  destination_dir?: string;
  file_name?: string;
  package_id?: PackageId;
}

export interface AnalyzedUrlItem {
  url: string;
  result?: PluginResult | null;
  error?: string | null;
}

export interface LinkGrabberItem {
  id: string;
  url: string;
  selected: boolean;
  added: boolean;
  result: PluginResult | null;
  error: string | null;
}

export type WsConnectionStatus =
  | 'connecting'
  | 'connected'
  | 'disconnected'
  | 'error';
