package dev.intentapp.intentd.store;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;

/**
 * SQLite store. Table and column names follow intentd's {@code intent-store/migrations/0001_init.sql}
 * for the subset this slice serves, so the two schemas can converge.
 */
public final class Store implements AutoCloseable {
    private static final String[] MIGRATIONS = {
        """
        CREATE TABLE workspace (
          id              TEXT PRIMARY KEY,
          title           TEXT NOT NULL,
          branch          TEXT NOT NULL,
          status          TEXT NOT NULL DEFAULT 'active',
          status_message  TEXT,
          archived        INTEGER NOT NULL DEFAULT 0,
          tags            TEXT NOT NULL DEFAULT '[]',
          created_at      TEXT NOT NULL,
          updated_at      TEXT NOT NULL
        );
        CREATE TABLE note (
          id           TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          content_type TEXT NOT NULL DEFAULT 'markdown',
          tags         TEXT NOT NULL DEFAULT '[]',
          is_pinned    INTEGER NOT NULL DEFAULT 0,
          is_archived  INTEGER NOT NULL DEFAULT 0,
          is_default   INTEGER NOT NULL DEFAULT 0,
          parent_id    TEXT,
          visibility   TEXT NOT NULL DEFAULT 'workspace',
          task_json    TEXT,
          rev          INTEGER NOT NULL DEFAULT 0,
          created_at   TEXT NOT NULL,
          updated_at   TEXT NOT NULL
        );
        CREATE INDEX idx_note_workspace ON note(workspace_id);
        CREATE TABLE client_identity (
          client_id  TEXT PRIMARY KEY,
          name       TEXT,
          first_seen TEXT NOT NULL,
          last_seen  TEXT NOT NULL
        );
        """,
        // intent-store 0021 + 0030 + 0121: one full snapshot per content write, newest 50 kept.
        """
        CREATE TABLE note_version (
          note_id      TEXT NOT NULL REFERENCES note(id) ON DELETE CASCADE,
          workspace_id TEXT NOT NULL,
          v            INTEGER NOT NULL,
          date         TEXT NOT NULL,
          author_id    TEXT NOT NULL,
          author_name  TEXT NOT NULL,
          author_type  TEXT NOT NULL,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          rev          INTEGER NULL,
          PRIMARY KEY (workspace_id, note_id, v)
        );
        CREATE INDEX idx_note_version_rev ON note_version(workspace_id, note_id, rev);
        """,
        // intent-store 0030 + 0017: note ids are unique per workspace, the spec note is "spec" in
        // every workspace, deleting a parent clears its children's parent_id, and versions follow
        // the composite key. Plus the idempotency table.
        """
        CREATE TABLE note_new (
          id           TEXT NOT NULL,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          content_type TEXT NOT NULL DEFAULT 'markdown',
          tags         TEXT NOT NULL DEFAULT '[]',
          is_pinned    INTEGER NOT NULL DEFAULT 0,
          is_archived  INTEGER NOT NULL DEFAULT 0,
          is_default   INTEGER NOT NULL DEFAULT 0,
          parent_id    TEXT,
          visibility   TEXT NOT NULL DEFAULT 'workspace',
          task_json    TEXT,
          rev          INTEGER NOT NULL DEFAULT 0,
          created_at   TEXT NOT NULL,
          updated_at   TEXT NOT NULL,
          PRIMARY KEY (id, workspace_id)
        );
        INSERT INTO note_new (id, workspace_id, title, content, content_type, tags, is_pinned,
          is_archived, is_default, parent_id, visibility, task_json, rev, created_at, updated_at)
        SELECT CASE WHEN n.is_default = 1 THEN 'spec' ELSE n.id END, n.workspace_id, n.title,
          n.content, n.content_type, n.tags, n.is_pinned, n.is_archived, n.is_default,
          CASE WHEN p.is_default = 1 THEN 'spec' ELSE n.parent_id END, n.visibility, n.task_json,
          n.rev, n.created_at, n.updated_at
        FROM note n LEFT JOIN note p ON p.id = n.parent_id;
        CREATE TABLE note_version_new (
          note_id      TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          v            INTEGER NOT NULL,
          date         TEXT NOT NULL,
          author_id    TEXT NOT NULL,
          author_name  TEXT NOT NULL,
          author_type  TEXT NOT NULL,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          rev          INTEGER NULL,
          PRIMARY KEY (workspace_id, note_id, v),
          FOREIGN KEY (note_id, workspace_id) REFERENCES note(id, workspace_id) ON DELETE CASCADE
        );
        INSERT INTO note_version_new (note_id, workspace_id, v, date, author_id, author_name,
          author_type, title, content, rev)
        SELECT CASE WHEN n.is_default = 1 THEN 'spec' ELSE nv.note_id END, nv.workspace_id, nv.v,
          nv.date, nv.author_id, nv.author_name, nv.author_type, nv.title, nv.content, nv.rev
        FROM note_version nv JOIN note n ON n.id = nv.note_id;
        DROP TABLE note_version;
        DROP TABLE note;
        ALTER TABLE note_new RENAME TO note;
        ALTER TABLE note_version_new RENAME TO note_version;
        CREATE INDEX idx_note_workspace ON note(workspace_id);
        CREATE INDEX idx_note_version_rev ON note_version(workspace_id, note_id, rev);
        CREATE TRIGGER note_parent_set_null_on_delete
        AFTER DELETE ON note
        BEGIN
          UPDATE note SET parent_id = NULL
          WHERE parent_id = OLD.id AND workspace_id = OLD.workspace_id;
        END;
        CREATE TABLE idempotency_key (
          workspace_id    TEXT NOT NULL,
          idempotency_key TEXT NOT NULL,
          method          TEXT NOT NULL,
          result_json     TEXT NOT NULL,
          created_at      TEXT NOT NULL,
          PRIMARY KEY (workspace_id, idempotency_key)
        );
        CREATE INDEX idx_idempotency_created ON idempotency_key(created_at);
        """,
        // intent-store 0028 + 0030: one line-attribution row per note, cascading with it.
        """
        CREATE TABLE note_line_attribution (
          note_id           TEXT NOT NULL,
          workspace_id      TEXT NOT NULL,
          computed_at       TEXT NOT NULL,
          attributions_json TEXT NOT NULL,
          PRIMARY KEY (workspace_id, note_id),
          FOREIGN KEY (note_id, workspace_id) REFERENCES note(id, workspace_id) ON DELETE CASCADE
        );
        CREATE INDEX idx_note_line_attribution_workspace ON note_line_attribution(workspace_id);
        """,
        // Not in intentd: rewrite stored timestamps with a fixed 9-digit fraction (see Ids.iso).
        """
        UPDATE workspace SET created_at = CASE WHEN length(created_at) = 20 THEN substr(created_at, 1, 19) || '.000000000Z' ELSE substr(created_at, 1, 20) || substr(substr(created_at, 21, length(created_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE created_at LIKE '____-__-__T__:__:__%Z';
        UPDATE workspace SET updated_at = CASE WHEN length(updated_at) = 20 THEN substr(updated_at, 1, 19) || '.000000000Z' ELSE substr(updated_at, 1, 20) || substr(substr(updated_at, 21, length(updated_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE updated_at LIKE '____-__-__T__:__:__%Z';
        UPDATE note SET created_at = CASE WHEN length(created_at) = 20 THEN substr(created_at, 1, 19) || '.000000000Z' ELSE substr(created_at, 1, 20) || substr(substr(created_at, 21, length(created_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE created_at LIKE '____-__-__T__:__:__%Z';
        UPDATE note SET updated_at = CASE WHEN length(updated_at) = 20 THEN substr(updated_at, 1, 19) || '.000000000Z' ELSE substr(updated_at, 1, 20) || substr(substr(updated_at, 21, length(updated_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE updated_at LIKE '____-__-__T__:__:__%Z';
        UPDATE note_version SET date = CASE WHEN length(date) = 20 THEN substr(date, 1, 19) || '.000000000Z' ELSE substr(date, 1, 20) || substr(substr(date, 21, length(date) - 21) || '000000000', 1, 9) || 'Z' END WHERE date LIKE '____-__-__T__:__:__%Z';
        UPDATE note_line_attribution SET computed_at = CASE WHEN length(computed_at) = 20 THEN substr(computed_at, 1, 19) || '.000000000Z' ELSE substr(computed_at, 1, 20) || substr(substr(computed_at, 21, length(computed_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE computed_at LIKE '____-__-__T__:__:__%Z';
        UPDATE idempotency_key SET created_at = CASE WHEN length(created_at) = 20 THEN substr(created_at, 1, 19) || '.000000000Z' ELSE substr(created_at, 1, 20) || substr(substr(created_at, 21, length(created_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE created_at LIKE '____-__-__T__:__:__%Z';
        """,
        // intent-store 0002 + 0030: comments, scoped by workspace, cascading with their note.
        // Threads derive from thread_id; the non-column fields live in extra_json.
        """
        CREATE TABLE comment (
          id            TEXT PRIMARY KEY,
          thread_id     TEXT NOT NULL,
          note_id       TEXT,
          workspace_id  TEXT NOT NULL,
          kind          TEXT NOT NULL,
          content       TEXT NOT NULL,
          author        TEXT NOT NULL,
          author_type   TEXT NOT NULL,
          status        TEXT NOT NULL DEFAULT 'open',
          parent_id     TEXT,
          anchor_json   TEXT NOT NULL,
          anchor_text   TEXT,
          extra_json    TEXT,
          created_at    TEXT NOT NULL,
          updated_at    TEXT NOT NULL,
          FOREIGN KEY (note_id, workspace_id) REFERENCES note(id, workspace_id) ON DELETE CASCADE
        );
        CREATE INDEX idx_comment_note ON comment(note_id, workspace_id);
        CREATE INDEX idx_comment_thread ON comment(thread_id);
        """,
        // intent-store 0003 + 0010 + 0051: the durable event log.
        """
        CREATE TABLE event (
          id              TEXT PRIMARY KEY,
          workspace_id    TEXT NOT NULL,
          timestamp       TEXT NOT NULL,
          event_type      TEXT NOT NULL,
          actor           TEXT NOT NULL,
          session_id      TEXT,
          correlation_id  TEXT,
          parent_event_id TEXT,
          data_json       TEXT NOT NULL DEFAULT '{}',
          metadata_json   TEXT
        );
        CREATE INDEX idx_event_ws_time ON event(workspace_id, timestamp);
        CREATE INDEX idx_event_type ON event(event_type);
        CREATE INDEX idx_event_session ON event(session_id);
        CREATE INDEX idx_event_type_time ON event(event_type, timestamp);
        """,
        // intent-store 0141: the note full-text index (FTS5, porter + unicode61), trigger-maintained.
        """
        CREATE TABLE note_search_ctx (
          search_id    INTEGER PRIMARY KEY,
          note_id      TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          is_archived  INTEGER NOT NULL,
          updated_at   TEXT NOT NULL,
          UNIQUE (note_id, workspace_id),
          FOREIGN KEY (note_id, workspace_id) REFERENCES note(id, workspace_id)
            ON DELETE CASCADE ON UPDATE CASCADE
        );
        CREATE VIRTUAL TABLE note_fts USING fts5(
          title, content, tags,
          content='',
          contentless_delete=1,
          tokenize='porter unicode61'
        );
        CREATE TRIGGER note_fts_after_insert AFTER INSERT ON note
        BEGIN
          INSERT INTO note_search_ctx(note_id, workspace_id, is_archived, updated_at)
          VALUES (new.id, new.workspace_id, new.is_archived, new.updated_at);
          INSERT INTO note_fts(rowid, title, content, tags)
          SELECT search_id, new.title, new.content,
                 COALESCE((SELECT group_concat(value, ' ') FROM json_each(new.tags) WHERE type = 'text'), '')
          FROM note_search_ctx WHERE note_id = new.id AND workspace_id = new.workspace_id;
        END;
        CREATE TRIGGER note_fts_after_delete AFTER DELETE ON note_search_ctx
        BEGIN
          DELETE FROM note_fts WHERE rowid = old.search_id;
        END;
        CREATE TRIGGER note_search_ctx_after_update
        AFTER UPDATE OF is_archived, updated_at ON note
        BEGIN
          UPDATE note_search_ctx SET is_archived = new.is_archived, updated_at = new.updated_at
          WHERE note_id = new.id AND workspace_id = new.workspace_id;
        END;
        CREATE TRIGGER note_fts_after_update
        AFTER UPDATE OF title, content, tags ON note
        WHEN old.title IS NOT new.title OR old.content IS NOT new.content OR old.tags IS NOT new.tags
        BEGIN
          DELETE FROM note_fts WHERE rowid = (
            SELECT search_id FROM note_search_ctx WHERE note_id = new.id AND workspace_id = new.workspace_id
          );
          INSERT INTO note_fts(rowid, title, content, tags)
          SELECT search_id, new.title, new.content,
                 COALESCE((SELECT group_concat(value, ' ') FROM json_each(new.tags) WHERE type = 'text'), '')
          FROM note_search_ctx WHERE note_id = new.id AND workspace_id = new.workspace_id;
        END;
        INSERT INTO note_search_ctx(note_id, workspace_id, is_archived, updated_at)
        SELECT id, workspace_id, is_archived, updated_at FROM note;
        INSERT INTO note_fts(rowid, title, content, tags)
        SELECT c.search_id, n.title, n.content,
               COALESCE((SELECT group_concat(value, ' ') FROM json_each(n.tags) WHERE type = 'text'), '')
        FROM note n JOIN note_search_ctx c ON c.note_id = n.id AND c.workspace_id = n.workspace_id;
        """,
        // intent-store 0008: settings that live in SQLite (state blobs, rules), JSON-encoded.
        """
        CREATE TABLE settings (
          key   TEXT PRIMARY KEY,
          value TEXT NOT NULL
        );
        """,
        // The rest of intentd's workspace columns; status takes intentd's casing (Active, Archived, ...).
        """
        ALTER TABLE workspace ADD COLUMN base_ref TEXT;
        ALTER TABLE workspace ADD COLUMN base_commit_sha TEXT;
        ALTER TABLE workspace ADD COLUMN status_image_asset_id TEXT;
        ALTER TABLE workspace ADD COLUMN attention TEXT NOT NULL DEFAULT 'none';
        ALTER TABLE workspace ADD COLUMN path TEXT;
        ALTER TABLE workspace ADD COLUMN repository_path TEXT;
        ALTER TABLE workspace ADD COLUMN repository_owner TEXT;
        ALTER TABLE workspace ADD COLUMN repository_name TEXT;
        ALTER TABLE workspace ADD COLUMN worktree_path TEXT;
        ALTER TABLE workspace ADD COLUMN scope TEXT;
        ALTER TABLE workspace ADD COLUMN skip_worktree INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE workspace ADD COLUMN is_remote INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE workspace ADD COLUMN default_model TEXT;
        ALTER TABLE workspace ADD COLUMN pr_number INTEGER;
        ALTER TABLE workspace ADD COLUMN pr_url TEXT;
        ALTER TABLE workspace ADD COLUMN pr_status TEXT;
        ALTER TABLE workspace ADD COLUMN active_pull_request TEXT;
        ALTER TABLE workspace ADD COLUMN pull_requests TEXT;
        ALTER TABLE workspace ADD COLUMN context_links TEXT;
        ALTER TABLE workspace ADD COLUMN archived_at TEXT;
        ALTER TABLE workspace ADD COLUMN last_activity TEXT;
        ALTER TABLE workspace ADD COLUMN token_usage TEXT;
        ALTER TABLE workspace ADD COLUMN setup_script TEXT;
        ALTER TABLE workspace ADD COLUMN checkout_mode TEXT;
        ALTER TABLE workspace ADD COLUMN browser_client_id TEXT;
        ALTER TABLE workspace ADD COLUMN last_content_activity TEXT;
        ALTER TABLE workspace ADD COLUMN retired_at TEXT;
        ALTER TABLE workspace ADD COLUMN label TEXT;
        ALTER TABLE workspace ADD COLUMN auto_archive_disabled INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE workspace ADD COLUMN plain_folder INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE workspace ADD COLUMN work_done INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE workspace ADD COLUMN parent_workspace_id TEXT;
        UPDATE workspace SET status = upper(substr(status, 1, 1)) || substr(status, 2);
        """,
        // Tombstones for deleted workspace ids (never recycled) and the store-only branch flag.
        """
        CREATE TABLE deleted_workspace_id (
          id                TEXT PRIMARY KEY,
          deleted_at        TEXT NOT NULL,
          plain_folder_path TEXT
        );
        ALTER TABLE workspace ADD COLUMN branch_auto_generated INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE workspace ADD COLUMN auto_commit_enabled INTEGER;
        """,
        // Secondary git roots of a workspace (agent-registered or auto-detected submodules).
        """
        CREATE TABLE workspace_git_root (
          id                      TEXT PRIMARY KEY,
          workspace_id            TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          path                    TEXT NOT NULL,
          source                  TEXT NOT NULL CHECK (source IN ('agent', 'auto')),
          repo_owner              TEXT,
          repo_name               TEXT,
          registered_by_agent_ids TEXT NOT NULL DEFAULT '[]',
          pr_number               INTEGER,
          pr_url                  TEXT,
          pr_status               TEXT,
          pull_requests           TEXT,
          created_at              TEXT NOT NULL,
          updated_at              TEXT NOT NULL,
          registered_commit_sha   TEXT
        );
        CREATE INDEX idx_workspace_git_root_workspace ON workspace_git_root(workspace_id);
        CREATE UNIQUE INDEX idx_workspace_git_root_identity ON workspace_git_root(workspace_id, path);
        """,
        // Known repositories for the create-workspace picker; they outlive their workspaces.
        """
        CREATE TABLE known_repo (
          path         TEXT PRIMARY KEY,
          name         TEXT NOT NULL,
          owner        TEXT,
          added_at     TEXT NOT NULL,
          last_used_at TEXT NOT NULL
        );
        """,
        // Attachment registry and idempotency-key bindings (file.placeAttachment, chunked uploads).
        """
        CREATE TABLE attachments (
          id           TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL,
          file_name    TEXT NOT NULL,
          mime_type    TEXT,
          size         INTEGER NOT NULL,
          uploaded_at  TEXT NOT NULL,
          stored_path  TEXT NOT NULL
        );
        CREATE INDEX idx_attachments_workspace ON attachments(workspace_id);
        CREATE TABLE attachment_idempotency_keys (
          workspace_id  TEXT NOT NULL,
          key           TEXT NOT NULL,
          attachment_id TEXT NOT NULL REFERENCES attachments(id),
          fingerprint   TEXT NOT NULL,
          created_at    TEXT NOT NULL,
          PRIMARY KEY (workspace_id, key)
        );
        CREATE INDEX idx_attachment_idempotency_keys_created ON attachment_idempotency_keys(created_at);
        CREATE INDEX idx_attachment_idempotency_keys_attachment ON attachment_idempotency_keys(attachment_id, workspace_id);
        """,
        // Saved scripts (intent-store 0025 / 0079 / 0139 / 0140 / 0148 / 0181 in their final shape).
        """
        CREATE TABLE script (
          id                 TEXT PRIMARY KEY,
          workspace_id       TEXT NOT NULL,
          name               TEXT NOT NULL,
          command            TEXT NOT NULL,
          cwd                TEXT,
          env                TEXT,
          mode               TEXT NOT NULL,
          category           TEXT,
          source             TEXT NOT NULL,
          auto_start         INTEGER,
          created_at         TEXT NOT NULL,
          updated_at         TEXT,
          was_running        INTEGER NOT NULL DEFAULT 0,
          purpose            TEXT NOT NULL DEFAULT 'saved',
          archived_at        TEXT,
          last_run           TEXT,
          pending_run_id     TEXT,
          pending_started_at TEXT,
          remote_author      TEXT,
          latest_run_id      TEXT,
          latest_run_result  TEXT
        );
        CREATE INDEX idx_script_workspace ON script(workspace_id);
        ALTER TABLE workspace ADD COLUMN scripts_initialized INTEGER NOT NULL DEFAULT 0;
        CREATE TRIGGER workspace_scripts_initialized_insert AFTER INSERT ON script
        BEGIN
          UPDATE workspace SET scripts_initialized = 1 WHERE id = new.workspace_id AND scripts_initialized = 0;
        END;
        """,
        // MCP OAuth token bags and the per-workspace MCP server disable (intent-store 0027 / 0111).
        """
        CREATE TABLE mcp_oauth_tokens (
          server_id  TEXT PRIMARY KEY,
          token_bag  TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
        CREATE TABLE workspace_mcp_disabled_server (
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          server_id    TEXT NOT NULL,
          created_at   TEXT NOT NULL,
          PRIMARY KEY (workspace_id, server_id)
        );
        """,
        // Agent sessions and their tables in intentd's final shape (intent-store 0004 … 0190,
        // dumped by applying every migration): sessions, messages, payloads, the queue and its
        // admissions, interrupted agents, task links, usage, metrics; the stats and content
        // triggers. FTS, search context and the monitor / review tables come with their features.
        """
        CREATE TABLE agent_session (
          id                  TEXT PRIMARY KEY,
          workspace_id        TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          backend_session_id  TEXT,
          acp_session_id      TEXT,
          name                TEXT NOT NULL,
          name_explicitly_set INTEGER NOT NULL DEFAULT 0,
          model               TEXT,
          provider            TEXT,
          status              TEXT NOT NULL,
          is_active           INTEGER NOT NULL DEFAULT 0,
          created_at          TEXT NOT NULL,
          updated_at          TEXT NOT NULL
        , parent_agent_id TEXT, specialist TEXT, task_note_id TEXT, skip_auto_commit INTEGER NOT NULL DEFAULT 0, completion_report TEXT, completion_report_timestamp TEXT, delegation_depth INTEGER, initial_message TEXT, context_references TEXT, image_blocks TEXT, is_background INTEGER NOT NULL DEFAULT 0, metadata TEXT, stop_reason TEXT, token_usage TEXT, token_usage_baseline TEXT, resolved_model TEXT, last_turn_model TEXT, last_turn_provider TEXT, last_assistant_preview TEXT, last_user_preview TEXT, attention_request_kind TEXT, attention_request_reason TEXT, attention_request_timestamp TEXT, last_message_role TEXT, stop_reason_timestamp TEXT, reasoning_effort TEXT, effort_levels TEXT, last_message_id TEXT, file_blocks TEXT, task_graph_enabled INTEGER NOT NULL DEFAULT 0, harness_version TEXT NOT NULL DEFAULT '1.0', harness_features TEXT, last_tool_use_preview TEXT, retired_at TEXT, message_count INTEGER NOT NULL DEFAULT 0, assistant_message_count INTEGER NOT NULL DEFAULT 0, conversation_bytes INTEGER NOT NULL DEFAULT 0, notifications_muted INTEGER NOT NULL DEFAULT 0, last_turn_effort TEXT, reasoning_effort_auto INTEGER NOT NULL DEFAULT 0, pinned INTEGER NOT NULL DEFAULT 0, permission_policy TEXT, auto_approve_proposed_workspaces INTEGER NOT NULL DEFAULT 0, goal TEXT, goal_set_by TEXT);
        CREATE TABLE agent_session_prompt (
          agent_id          TEXT PRIMARY KEY NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          system_prompt     TEXT,
          prompt_breakdown  TEXT
        );
        CREATE TABLE agent_message (
          id         TEXT PRIMARY KEY,
          agent_id   TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          seq        INTEGER NOT NULL,
          role       TEXT NOT NULL,
          content    TEXT NOT NULL,
          created_at TEXT NOT NULL, metadata TEXT, thumbnails TEXT, usage_model TEXT, usage_origin TEXT,
          UNIQUE(agent_id, seq)
        );
        CREATE TABLE "agent_message_payload" (
          message_id    TEXT NOT NULL,
          agent_id      TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          block_ordinal INTEGER NOT NULL,
          kind          TEXT NOT NULL,
          encoding      TEXT NOT NULL,
          body          BLOB NOT NULL,
          PRIMARY KEY (message_id, block_ordinal, kind)
        );
        CREATE TABLE agent_queue (
          id         TEXT PRIMARY KEY,
          agent_id   TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          position   INTEGER NOT NULL,
          payload    TEXT NOT NULL,
          created_at TEXT NOT NULL
        , turn_id TEXT);
        CREATE TABLE agent_queue_admission (
         id TEXT PRIMARY KEY, agent_id TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
         workspace_id TEXT NOT NULL, turn_id TEXT NOT NULL, payload TEXT NOT NULL,
         created_at TEXT NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('pending','accepted','completed'))
        );
        CREATE TABLE interrupted_agent (
          agent_id       TEXT PRIMARY KEY,
          workspace_id   TEXT NOT NULL,
          prev_status    TEXT NOT NULL,
          interrupted_at TEXT NOT NULL,
          resolution     TEXT NOT NULL DEFAULT 'pending',
          resolved_at    TEXT
        , reason TEXT);
        CREATE TABLE task_agent_link (
            workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
            note_id      TEXT NOT NULL,
            task_key     TEXT NOT NULL,
            task_text    TEXT NOT NULL,
            agent_id     TEXT NOT NULL,
            created_at   INTEGER NOT NULL,
            PRIMARY KEY (workspace_id, note_id, task_key)
        );
        CREATE TABLE agent_flipped_completion (
          agent_id     TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          workspace_id TEXT NOT NULL,
          task_note_id TEXT NOT NULL,
          recorded_at  TEXT NOT NULL,
          PRIMARY KEY (agent_id, workspace_id, task_note_id)
        );
        CREATE TABLE agent_dismissal_notice (
            agent_id TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
            message_id TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (agent_id, message_id)
        );
        CREATE TABLE agent_metrics (
          agent_id      TEXT NOT NULL,
          workspace_id  TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          additions     INTEGER NOT NULL DEFAULT 0,
          deletions     INTEGER NOT NULL DEFAULT 0,
          files_changed INTEGER NOT NULL DEFAULT 0,
          updated_at    TEXT NOT NULL,
          PRIMARY KEY (workspace_id, agent_id)
        );
        CREATE TABLE agent_usage_cell (
          agent_id             TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          model                TEXT NOT NULL,
          input_tokens         INTEGER NOT NULL DEFAULT 0,
          output_tokens        INTEGER NOT NULL DEFAULT 0,
          cache_read_tokens    INTEGER NOT NULL DEFAULT 0,
          cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
          thought_tokens       INTEGER NOT NULL DEFAULT 0,
          costs_json           TEXT NOT NULL DEFAULT '{}',
          human_messages       INTEGER NOT NULL DEFAULT 0,
          agent_messages       INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY (agent_id, model)
        );
        CREATE TABLE agent_stop_redelivery (
          agent_id   TEXT PRIMARY KEY REFERENCES agent_session(id) ON DELETE CASCADE,
          payload    TEXT NOT NULL,
          created_at TEXT NOT NULL
        );
        CREATE UNIQUE INDEX idx_agent_message_id_agent ON agent_message(id, agent_id);
        CREATE INDEX idx_agent_message_payload_agent ON agent_message_payload(agent_id);
        CREATE INDEX idx_agent_metrics_agent ON agent_metrics(agent_id);
        CREATE INDEX idx_agent_queue_agent ON agent_queue(agent_id, position);
        CREATE INDEX idx_agent_parent ON agent_session(parent_agent_id);
        CREATE INDEX idx_agent_session_unread_top_level ON agent_session(
            workspace_id,
            last_message_id,
            json_extract(metadata, '$.lastSeenMessageId')
        ) WHERE parent_agent_id IS NULL
            AND is_background = 0
            AND status <> 'deleted'
            AND last_message_id IS NOT NULL
            AND last_message_role = 'assistant'
            AND retired_at IS NULL
            AND notifications_muted = 0;
        CREATE INDEX idx_agent_workspace ON agent_session(workspace_id);
        CREATE INDEX idx_agent_workspace_retired ON agent_session(workspace_id)
            WHERE retired_at IS NOT NULL;
        CREATE INDEX idx_interrupted_resolution ON interrupted_agent(resolution);
        CREATE INDEX idx_interrupted_workspace ON interrupted_agent(workspace_id);
        CREATE INDEX idx_task_agent_link_agent ON task_agent_link(workspace_id, agent_id);
        CREATE INDEX idx_task_agent_link_workspace ON task_agent_link(workspace_id);
        CREATE TRIGGER agent_message_agent_guard_for_payloads
        BEFORE INSERT ON agent_message
        WHEN EXISTS (
          SELECT 1 FROM agent_message_payload p
          WHERE p.message_id = new.id AND p.agent_id <> new.agent_id
        )
        BEGIN
          SELECT RAISE(ABORT, 'agent_message.agent_id does not match its staged agent_message_payload rows');
        END;
        CREATE TRIGGER agent_message_payload_after_message_delete
        AFTER DELETE ON agent_message
        BEGIN
          DELETE FROM agent_message_payload WHERE message_id = old.id;
        END;
        CREATE TRIGGER agent_session_stats_after_message_delete
        AFTER DELETE ON agent_message
        BEGIN
          UPDATE agent_session SET
            message_count = message_count - 1,
            assistant_message_count = assistant_message_count - (old.role = 'assistant'),
            conversation_bytes = conversation_bytes - OCTET_LENGTH(old.content)
          WHERE id = old.agent_id;
        END;
        CREATE TRIGGER agent_session_stats_after_message_insert
        AFTER INSERT ON agent_message
        BEGIN
          UPDATE agent_session SET
            message_count = message_count + 1,
            assistant_message_count = assistant_message_count + (new.role = 'assistant'),
            conversation_bytes = conversation_bytes + OCTET_LENGTH(new.content)
          WHERE id = new.agent_id;
        END;
        CREATE TRIGGER agent_session_stats_after_message_update
        AFTER UPDATE OF role, content ON agent_message
        BEGIN
          UPDATE agent_session SET
            assistant_message_count = assistant_message_count
              + (new.role = 'assistant') - (old.role = 'assistant'),
            conversation_bytes = conversation_bytes
              + OCTET_LENGTH(new.content) - OCTET_LENGTH(old.content)
          WHERE id = new.agent_id;
        END;
        CREATE TRIGGER workspace_content_message_insert AFTER INSERT ON agent_message
        WHEN new.role IN ('user', 'assistant') AND julianday(new.created_at) IS NOT NULL
        BEGIN
          UPDATE workspace SET last_content_activity = new.created_at
          WHERE id = (SELECT workspace_id FROM agent_session WHERE id = new.agent_id)
            AND (last_content_activity IS NULL OR julianday(last_content_activity) IS NULL
              OR julianday(new.created_at) > julianday(last_content_activity));
        END;
        CREATE TRIGGER workspace_content_message_update AFTER UPDATE OF created_at, role, agent_id ON agent_message
        WHEN new.role IN ('user', 'assistant') AND julianday(new.created_at) IS NOT NULL
        BEGIN
          UPDATE workspace SET last_content_activity = new.created_at
          WHERE id = (SELECT workspace_id FROM agent_session WHERE id = new.agent_id)
            AND (last_content_activity IS NULL OR julianday(last_content_activity) IS NULL
              OR julianday(new.created_at) > julianday(last_content_activity));
        END;
        CREATE TRIGGER agent_message_payload_agent_guard
        BEFORE INSERT ON agent_message_payload
        WHEN EXISTS (
          SELECT 1 FROM agent_message m
          WHERE m.id = new.message_id AND m.agent_id <> new.agent_id
        )
        BEGIN
          SELECT RAISE(ABORT, 'agent_message_payload.agent_id does not match the owning agent_message');
        END;
        CREATE TRIGGER agent_session_stats_after_payload_delete
        AFTER DELETE ON agent_message_payload
        BEGIN
          UPDATE agent_session SET
            conversation_bytes = conversation_bytes - OCTET_LENGTH(old.body)
          WHERE id = old.agent_id;
        END;
        CREATE TRIGGER agent_session_stats_after_payload_insert
        AFTER INSERT ON agent_message_payload
        BEGIN
          UPDATE agent_session SET
            conversation_bytes = conversation_bytes + OCTET_LENGTH(new.body)
          WHERE id = new.agent_id;
        END;
        CREATE TRIGGER agent_session_stats_after_payload_update
        AFTER UPDATE OF body ON agent_message_payload
        BEGIN
          UPDATE agent_session SET
            conversation_bytes = conversation_bytes
              - OCTET_LENGTH(old.body) + OCTET_LENGTH(new.body)
          WHERE id = new.agent_id;
        END;
        """,
        // intent-store 0125 + 0126 + 0130 (+ 0171's role set): principals, the minted primary
        // principal, workspace owners and membership.
        """
        CREATE TABLE principal (
          id              TEXT PRIMARY KEY,
          github_user_id  INTEGER UNIQUE,
          login           TEXT,
          display_name    TEXT,
          avatar_url      TEXT,
          is_primary      INTEGER NOT NULL DEFAULT 0 CHECK (is_primary IN (0, 1)),
          created_at      TEXT NOT NULL,
          updated_at      TEXT NOT NULL
        , identity_provider TEXT, instance_host TEXT, external_user_id TEXT);
        CREATE UNIQUE INDEX principal_primary_uq ON principal (is_primary) WHERE is_primary = 1;
        CREATE UNIQUE INDEX principal_identity_uq
            ON principal (identity_provider, instance_host, external_user_id)
         WHERE identity_provider IS NOT NULL;
        CREATE TABLE workspace_member (
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          principal_id TEXT NOT NULL REFERENCES principal(id) ON DELETE CASCADE,
          role TEXT NOT NULL CHECK (role IN ('owner', 'collaborator', 'manager')),
          added_at TEXT NOT NULL,
          PRIMARY KEY (workspace_id, principal_id)
        );
        CREATE INDEX workspace_member_principal_idx ON workspace_member (principal_id);
        CREATE UNIQUE INDEX workspace_member_owner_uq ON workspace_member (workspace_id) WHERE role = 'owner';
        ALTER TABLE workspace ADD COLUMN legacy_author_principal_id TEXT;
        ALTER TABLE workspace ADD COLUMN owner_principal_id TEXT;
        INSERT INTO principal (id, github_user_id, login, display_name, avatar_url, is_primary, created_at, updated_at)
        SELECT
          lower(
            hex(randomblob(4)) || '-' || hex(randomblob(2)) || '-4' || substr(hex(randomblob(2)), 2)
            || '-' || substr('89ab', (abs(random()) % 4) + 1, 1) || substr(hex(randomblob(2)), 2)
            || '-' || hex(randomblob(6))
          ),
          NULL, NULL, NULL, NULL, 1,
          strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
          strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
        WHERE NOT EXISTS (SELECT 1 FROM principal WHERE is_primary = 1);
        UPDATE workspace
        SET owner_principal_id = (SELECT id FROM principal WHERE is_primary = 1)
        WHERE owner_principal_id IS NULL;
        UPDATE workspace
        SET legacy_author_principal_id = (SELECT id FROM principal WHERE is_primary = 1)
        WHERE legacy_author_principal_id IS NULL;
        INSERT OR IGNORE INTO workspace_member (workspace_id, principal_id, role, added_at)
        SELECT w.id, p.id, 'owner', strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
        FROM workspace w, principal p
        WHERE p.is_primary = 1;
        CREATE TRIGGER workspace_owner_default_ai
        AFTER INSERT ON workspace
        BEGIN
          UPDATE workspace
          SET owner_principal_id = (SELECT id FROM principal WHERE is_primary = 1)
          WHERE id = NEW.id AND owner_principal_id IS NULL;

          INSERT OR IGNORE INTO workspace_member (workspace_id, principal_id, role, added_at)
          SELECT NEW.id, p.id, 'owner', strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
          FROM principal p
          WHERE p.id = COALESCE(NEW.owner_principal_id, (SELECT id FROM principal WHERE is_primary = 1));
        END;
        """,
        // intent-store 0061: persisted agent-owned event subscriptions (event.subscribe / agent.subscribe).
        """
        CREATE TABLE IF NOT EXISTS event_subscription (
          id                  TEXT PRIMARY KEY,
          workspace_id        TEXT NOT NULL,
          subscriber_agent_id TEXT NOT NULL,
          event_types         TEXT NOT NULL,
          exclude_self        INTEGER NOT NULL DEFAULT 1,
          batch_window_ms     INTEGER NOT NULL DEFAULT 500,
          created_at          TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_event_subscription_agent ON event_subscription(subscriber_agent_id);
        """,
        // intent-store 0049 + 0072 + 0073 + 0105 (completion watches) and 0043 (delegation groups).
        """
        CREATE TABLE IF NOT EXISTS completion_watch (
          id                  TEXT PRIMARY KEY,
          parent_workspace_id TEXT NOT NULL,
          child_workspace_id  TEXT NOT NULL,
          parent_agent_id     TEXT NOT NULL,
          parent_agent_name   TEXT NOT NULL DEFAULT '',
          child_agent_id      TEXT NOT NULL,
          group_id            TEXT,
          report_delivered    INTEGER NOT NULL DEFAULT 0,
          wake_on_attention   INTEGER NOT NULL DEFAULT 0,
          created_at          TEXT NOT NULL,
          completion_only     INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_completion_watch_parent ON completion_watch(parent_agent_id);
        CREATE INDEX IF NOT EXISTS idx_completion_watch_child ON completion_watch(child_agent_id);
        CREATE TABLE IF NOT EXISTS delegation_group (
          group_id            TEXT PRIMARY KEY,
          workspace_id        TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          parent_agent_id     TEXT NOT NULL,
          await_mode          TEXT NOT NULL,
          expected_agent_ids  TEXT NOT NULL,
          completed_agent_ids TEXT NOT NULL DEFAULT '[]',
          deleted_agent_ids   TEXT NOT NULL DEFAULT '[]',
          sealed              INTEGER NOT NULL DEFAULT 0,
          delivered           INTEGER NOT NULL DEFAULT 0,
          event_summaries     TEXT NOT NULL DEFAULT '[]',
          raw_events          TEXT NOT NULL DEFAULT '[]',
          created_at          TEXT NOT NULL,
          updated_at          TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_delegation_group_workspace ON delegation_group(workspace_id);
        CREATE INDEX IF NOT EXISTS idx_delegation_group_parent ON delegation_group(parent_agent_id);
        CREATE INDEX IF NOT EXISTS idx_delegation_group_delivered ON delegation_group(delivered);
        """,
        // intent-store 0075 + 0076 + 0077 + 0078 + 0084 + 0107 + 0143: background hooks.
        """
        CREATE TABLE IF NOT EXISTS hook (
          hook_id        TEXT PRIMARY KEY,
          workspace_id   TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          agent_id       TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          name           TEXT NOT NULL,
          code           TEXT NOT NULL,
          delay_ms       INTEGER NOT NULL,
          state          TEXT NOT NULL CHECK (state IN
                           ('scheduled', 'running', 'dispatched', 'evicted', 'cancelled', 'expired')),
          created_at     TEXT NOT NULL,
          last_run_at    TEXT,
          next_run_at    TEXT,
          run_count      INTEGER NOT NULL DEFAULT 0,
          last_error     TEXT,
          last_logs      TEXT,
          last_state     TEXT,
          expires_at     TEXT,
          perpetual      INTEGER NOT NULL DEFAULT 0,
          dispatch_count INTEGER NOT NULL DEFAULT 0,
          cron           TEXT,
          run_at         TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_hook_workspace ON hook(workspace_id);
        CREATE INDEX IF NOT EXISTS idx_hook_agent ON hook(agent_id);
        CREATE INDEX IF NOT EXISTS idx_hook_state ON hook(state);
        CREATE INDEX IF NOT EXISTS idx_hook_active_agent ON hook(agent_id, created_at) WHERE state IN ('scheduled', 'running');
        CREATE INDEX IF NOT EXISTS idx_hook_active_workspace ON hook(workspace_id, created_at) WHERE state IN ('scheduled', 'running');
        """,
        // intent-store 0074 + 0112: the agent message full-text index and its search context
        // (json_extract for ->> and an ordered subquery for group_concat ORDER BY: the same text,
        // and the schema stays readable by SQLite before 3.44).
        """
        CREATE VIRTUAL TABLE IF NOT EXISTS agent_message_fts USING fts5(
          text,
          content='',
          contentless_delete=1,
          tokenize='porter unicode61'
        );
        CREATE TRIGGER agent_message_fts_after_insert AFTER INSERT ON agent_message
        WHEN new.role IN ('user', 'assistant')
        BEGIN
          INSERT INTO agent_message_fts(rowid, text)
          VALUES (new.rowid, CASE
            WHEN json_valid(new.content) = 0 THEN new.content
            WHEN json_type(new.content) = 'text' THEN json_extract(new.content, '$')
            WHEN json_type(new.content) = 'array' THEN COALESCE(
              (SELECT group_concat(t, ' ') FROM (SELECT json_extract(new.content, je.fullkey || '.text') AS t
                 FROM json_each(new.content) AS je
                 WHERE json_type(new.content, je.fullkey || '.text') = 'text'
                 ORDER BY je.key)),
              '')
            ELSE json(new.content)
          END);
        END;
        CREATE TRIGGER agent_message_fts_after_delete AFTER DELETE ON agent_message
        WHEN old.role IN ('user', 'assistant')
        BEGIN
          DELETE FROM agent_message_fts WHERE rowid = old.rowid;
        END;
        CREATE TRIGGER agent_message_fts_after_update
        AFTER UPDATE OF role, content ON agent_message
        BEGIN
          DELETE FROM agent_message_fts WHERE rowid = old.rowid;
          INSERT INTO agent_message_fts(rowid, text)
          SELECT new.rowid, CASE
            WHEN json_valid(new.content) = 0 THEN new.content
            WHEN json_type(new.content) = 'text' THEN json_extract(new.content, '$')
            WHEN json_type(new.content) = 'array' THEN COALESCE(
              (SELECT group_concat(t, ' ') FROM (SELECT json_extract(new.content, je.fullkey || '.text') AS t
                 FROM json_each(new.content) AS je
                 WHERE json_type(new.content, je.fullkey || '.text') = 'text'
                 ORDER BY je.key)),
              '')
            ELSE json(new.content)
          END
          WHERE new.role IN ('user', 'assistant');
        END;
        INSERT INTO agent_message_fts(rowid, text)
        SELECT m.rowid, CASE
            WHEN json_valid(m.content) = 0 THEN m.content
            WHEN json_type(m.content) = 'text' THEN json_extract(m.content, '$')
            WHEN json_type(m.content) = 'array' THEN COALESCE(
              (SELECT group_concat(t, ' ') FROM (SELECT json_extract(m.content, je.fullkey || '.text') AS t
                 FROM json_each(m.content) AS je
                 WHERE json_type(m.content, je.fullkey || '.text') = 'text'
                 ORDER BY je.key)),
              '')
            ELSE json(m.content)
          END
        FROM agent_message m
        WHERE m.role IN ('user', 'assistant');
        CREATE TABLE IF NOT EXISTS agent_message_search_ctx (
          message_rowid INTEGER PRIMARY KEY,
          agent_id      TEXT NOT NULL,
          workspace_id  TEXT NOT NULL,
          role          TEXT NOT NULL
        );
        CREATE TRIGGER agent_message_search_ctx_after_insert AFTER INSERT ON agent_message
        WHEN new.role IN ('user', 'assistant')
        BEGIN
          INSERT INTO agent_message_search_ctx(message_rowid, agent_id, workspace_id, role)
          SELECT new.rowid, new.agent_id, s.workspace_id, new.role
          FROM agent_session s WHERE s.id = new.agent_id;
        END;
        CREATE TRIGGER agent_message_search_ctx_after_delete AFTER DELETE ON agent_message
        WHEN old.role IN ('user', 'assistant')
        BEGIN
          DELETE FROM agent_message_search_ctx WHERE message_rowid = old.rowid;
        END;
        CREATE TRIGGER agent_message_search_ctx_after_update
        AFTER UPDATE OF role, agent_id ON agent_message
        BEGIN
          DELETE FROM agent_message_search_ctx WHERE message_rowid = old.rowid;
          INSERT INTO agent_message_search_ctx(message_rowid, agent_id, workspace_id, role)
          SELECT new.rowid, new.agent_id, s.workspace_id, new.role
          FROM agent_session s
          WHERE s.id = new.agent_id AND new.role IN ('user', 'assistant');
        END;
        INSERT INTO agent_message_search_ctx(message_rowid, agent_id, workspace_id, role)
        SELECT m.rowid, m.agent_id, s.workspace_id, m.role
        FROM agent_message m
        JOIN agent_session s ON s.id = m.agent_id
        WHERE m.role IN ('user', 'assistant');
        """,
        // intent-store 0142 + 0157 (script monitors; the delete triggers that end them with their owner).
        """
        CREATE TABLE IF NOT EXISTS script_notification_job (
          wake_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, agent_id TEXT NOT NULL,
          script_id TEXT NOT NULL, run_id TEXT NOT NULL, metadata TEXT NOT NULL,
          body TEXT NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('pending','message-persisted')),
          created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS script_notification_owner ON script_notification_job(agent_id);
        CREATE TABLE IF NOT EXISTS script_monitor (
          id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, agent_id TEXT NOT NULL,
          script_id TEXT NOT NULL, run_id TEXT NOT NULL,
          state TEXT NOT NULL CHECK(state='active'), row_json TEXT NOT NULL,
          created_at TEXT NOT NULL, cancel_intent INTEGER NOT NULL DEFAULT 0
        );
        CREATE UNIQUE INDEX IF NOT EXISTS script_monitor_owner ON script_monitor(workspace_id,script_id);
        CREATE INDEX IF NOT EXISTS script_monitor_agent ON script_monitor(agent_id,state);
        CREATE INDEX IF NOT EXISTS script_monitor_workspace ON script_monitor(workspace_id,created_at,id);
        CREATE TRIGGER script_monitor_owner_retired AFTER UPDATE OF retired_at ON agent_session WHEN new.retired_at IS NOT NULL
        BEGIN
         DELETE FROM script_monitor WHERE agent_id=new.id;
         DELETE FROM script_notification_job WHERE agent_id=new.id;
         DELETE FROM agent_queue_admission WHERE agent_id=new.id;
         DELETE FROM agent_queue WHERE json_valid(payload) AND json_extract(payload,'$.messageMetadata.type')='script_monitor_wake' AND agent_id=new.id;
        END;
        CREATE TRIGGER script_monitor_owner_deleted BEFORE DELETE ON agent_session
        BEGIN
         DELETE FROM script_monitor WHERE agent_id=old.id;
         DELETE FROM script_notification_job WHERE agent_id=old.id;
         DELETE FROM agent_queue_admission WHERE agent_id=old.id;
         DELETE FROM agent_queue WHERE json_valid(payload) AND json_extract(payload,'$.messageMetadata.type')='script_monitor_wake' AND agent_id=old.id;
        END;
        CREATE TRIGGER script_monitor_workspace_archived AFTER UPDATE OF archived ON workspace WHEN new.archived=1
        BEGIN
         DELETE FROM script_monitor WHERE workspace_id=new.id;
         DELETE FROM script_notification_job WHERE workspace_id=new.id;
         DELETE FROM agent_queue_admission WHERE workspace_id=new.id;
         DELETE FROM agent_queue WHERE json_valid(payload) AND json_extract(payload,'$.messageMetadata.type')='script_monitor_wake' AND json_extract(payload,'$.messageMetadata.workspaceId')=new.id;
        END;
        CREATE TRIGGER script_monitor_workspace_deleted BEFORE DELETE ON workspace
        BEGIN
         DELETE FROM script_monitor WHERE workspace_id=old.id;
         DELETE FROM script_notification_job WHERE workspace_id=old.id;
         DELETE FROM agent_queue_admission WHERE workspace_id=old.id;
         DELETE FROM agent_queue WHERE json_valid(payload) AND json_extract(payload,'$.messageMetadata.type')='script_monitor_wake' AND json_extract(payload,'$.messageMetadata.workspaceId')=old.id;
        END;
        CREATE TRIGGER script_monitor_registration_fence BEFORE INSERT ON script_monitor
        WHEN NOT EXISTS (SELECT 1 FROM agent_session a JOIN workspace w ON w.id=a.workspace_id
         WHERE a.id=new.agent_id AND a.workspace_id=new.workspace_id AND a.retired_at IS NULL AND w.archived=0)
        BEGIN
         SELECT RAISE(ABORT,'script monitor lifecycle fence');
        END;
        """,
        // intent-store 0036 + 0041: workspace context items and the UI context.
        """
        CREATE TABLE IF NOT EXISTS workspace_context_item (
            workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
            id           TEXT NOT NULL,
            ordinal      INTEGER NOT NULL,
            payload      TEXT NOT NULL,
            PRIMARY KEY (workspace_id, id)
        );
        CREATE INDEX IF NOT EXISTS idx_workspace_context_item_workspace_ordinal
            ON workspace_context_item(workspace_id, ordinal);
        CREATE TABLE IF NOT EXISTS workspace_ui_context (
            workspace_id TEXT PRIMARY KEY REFERENCES workspace(id) ON DELETE CASCADE,
            payload      TEXT NOT NULL
        );
        """,
        // intent-store 0033: the virtual Assistant workspace row, so agent_session's
        // foreign key holds for Assistant agents (the wire shape is synthesized on read).
        """
        INSERT OR IGNORE INTO workspace (id, title, branch, status, attention, skip_worktree, is_remote, archived, tags, created_at, updated_at)
        VALUES ('__chief__', 'Chief of Staff', '', 'Active', 'none', 0, 0, 0, '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z');
        """,
        // intent-store 0007 + 0050: composer drafts per (workspace, agent, client).
        """
        CREATE TABLE IF NOT EXISTS draft (
          workspace_id TEXT NOT NULL,
          agent_id     TEXT NOT NULL,
          client_id    TEXT NOT NULL REFERENCES client_identity(client_id) ON DELETE CASCADE,
          text         TEXT NOT NULL,
          updated_at   TEXT NOT NULL,
          attachments  TEXT,
          PRIMARY KEY (workspace_id, agent_id, client_id)
        );
        CREATE INDEX IF NOT EXISTS idx_draft_client ON draft(client_id);
        """,
        // intent-store 0006 + 0062: agent change attribution, working-tree diffs, line metrics.
        """
        CREATE TABLE IF NOT EXISTS tracked_changes (
          id            TEXT PRIMARY KEY,
          workspace_id  TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          path          TEXT NOT NULL,
          stage         TEXT NOT NULL,
          status        TEXT NOT NULL,
          agent_id      TEXT,
          session_id    TEXT,
          turn          INTEGER,
          commit_hash   TEXT,
          old_blob_sha  TEXT,
          new_blob_sha  TEXT,
          additions     INTEGER NOT NULL DEFAULT 0,
          deletions     INTEGER NOT NULL DEFAULT 0,
          created_at    TEXT NOT NULL,
          updated_at    TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_tracked_changes_ws ON tracked_changes(workspace_id);
        CREATE INDEX IF NOT EXISTS idx_tracked_changes_commit ON tracked_changes(commit_hash);
        CREATE INDEX IF NOT EXISTS idx_tracked_changes_agent ON tracked_changes(agent_id);
        CREATE INDEX IF NOT EXISTS idx_tracked_changes_ws_path_stage_agent ON tracked_changes(workspace_id, path, stage, agent_id);
        CREATE TABLE IF NOT EXISTS diffs (
          id            TEXT PRIMARY KEY,
          workspace_id  TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          file_path     TEXT NOT NULL,
          staged        INTEGER NOT NULL DEFAULT 0,
          old_content   TEXT,
          new_content   TEXT,
          hunks_json    TEXT NOT NULL DEFAULT '[]',
          created_at    TEXT NOT NULL,
          updated_at    TEXT NOT NULL,
          UNIQUE(workspace_id, file_path, staged)
        );
        CREATE INDEX IF NOT EXISTS idx_diffs_ws ON diffs(workspace_id);
        CREATE TABLE IF NOT EXISTS workspace_metrics (
          workspace_id  TEXT PRIMARY KEY REFERENCES workspace(id) ON DELETE CASCADE,
          additions     INTEGER NOT NULL DEFAULT 0,
          deletions     INTEGER NOT NULL DEFAULT 0,
          files_changed INTEGER NOT NULL DEFAULT 0,
          updated_at    TEXT NOT NULL
        );
        """,
        // usage statistics (0056/0057/0059/0069/0083/0087/0201): the global hourly
        // usage buckets behind stats.getUsage and the per-minute token rate behind
        // stats.getRateHistory.
        """
        CREATE TABLE IF NOT EXISTS usage_stats_hourly (
          bucket_utc            TEXT NOT NULL,
          model                 TEXT NOT NULL,
          provider              TEXT NOT NULL DEFAULT 'unknown',
          input_tokens          INTEGER NOT NULL DEFAULT 0,
          output_tokens         INTEGER NOT NULL DEFAULT 0,
          cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
          cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
          runs                  INTEGER NOT NULL DEFAULT 0,
          sessions_started      INTEGER NOT NULL DEFAULT 0,
          longest_run_ms        INTEGER NOT NULL DEFAULT 0,
          lines_added           INTEGER NOT NULL DEFAULT 0,
          lines_deleted         INTEGER NOT NULL DEFAULT 0,
          local_date            TEXT,
          local_hour            INTEGER,
          thought_tokens        INTEGER NOT NULL DEFAULT 0,
          tool_calls            INTEGER NOT NULL DEFAULT 0,
          tool_calls_failed     INTEGER NOT NULL DEFAULT 0,
          total_run_ms          INTEGER NOT NULL DEFAULT 0,
          sub_agent_sessions_started INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY (bucket_utc, model, provider)
        );
        CREATE TABLE IF NOT EXISTS usage_rate_minutely (
          bucket_utc            TEXT NOT NULL PRIMARY KEY,
          input_tokens          INTEGER NOT NULL DEFAULT 0,
          output_tokens         INTEGER NOT NULL DEFAULT 0,
          cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
          cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
          thought_tokens        INTEGER NOT NULL DEFAULT 0
        ) WITHOUT ROWID;
                """,
        // workspace discussions (0165-0174): the final schema of the discussion tables, and
        // host_member (0171) which the eligibility rule reads.
        """
        CREATE TABLE IF NOT EXISTS host_member (
          principal_id TEXT PRIMARY KEY REFERENCES principal(id) ON DELETE CASCADE,
          added_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS discussion_conversation (
          id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          kind TEXT NOT NULL CHECK(kind IN ('direct','group')),
          participants_json TEXT NOT NULL,
          created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS discussion_conversation_workspace ON discussion_conversation(workspace_id,id);
        CREATE TABLE IF NOT EXISTS discussion_participant (
          conversation_id TEXT NOT NULL REFERENCES discussion_conversation(id) ON DELETE CASCADE,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          source_principal_id TEXT NOT NULL,
          principal_id TEXT,
          PRIMARY KEY(conversation_id,source_principal_id)
        );
        CREATE INDEX IF NOT EXISTS discussion_participant_access ON discussion_participant(workspace_id,principal_id,conversation_id);
        CREATE TABLE IF NOT EXISTS workspace_discussion_message (
          id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          conversation_id TEXT NOT NULL DEFAULT 'default',
          sequence INTEGER NOT NULL CHECK(sequence > 0),
          principal_id TEXT,
          client_message_id TEXT NOT NULL,
          body TEXT NOT NULL,
          author_json TEXT NOT NULL,
          created_at TEXT NOT NULL,
          reply_to_message_id TEXT,
          reply_to_json TEXT,
          reactions_json TEXT NOT NULL DEFAULT '[]',
          reaction_version INTEGER NOT NULL DEFAULT 0 CHECK (reaction_version >= 0),
          agent_id TEXT,
          recipient_agent_ids_json TEXT NOT NULL DEFAULT '[]',
          agent_activity_json TEXT NOT NULL DEFAULT '[]',
          agent_mentions_json TEXT NOT NULL DEFAULT '[]',
          principal_mentions_json TEXT NOT NULL DEFAULT '[]',
          UNIQUE(workspace_id,conversation_id,sequence),
          UNIQUE(workspace_id,principal_id,client_message_id)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS discussion_message_scope ON workspace_discussion_message(workspace_id,id);
        CREATE UNIQUE INDEX IF NOT EXISTS discussion_agent_retry ON workspace_discussion_message(workspace_id,agent_id,client_message_id);
        CREATE TABLE IF NOT EXISTS discussion_agent_grant (
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          conversation_id TEXT NOT NULL,
          agent_id TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          PRIMARY KEY(workspace_id,conversation_id,agent_id)
        );
        CREATE TABLE IF NOT EXISTS discussion_agent_delivery (
          message_id TEXT NOT NULL REFERENCES workspace_discussion_message(id) ON DELETE CASCADE,
          agent_id TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          PRIMARY KEY(message_id,agent_id)
        );
        CREATE TABLE IF NOT EXISTS discussion_agent_activity (
          message_id TEXT NOT NULL REFERENCES workspace_discussion_message(id) ON DELETE CASCADE,
          agent_id TEXT NOT NULL,
          attempt INTEGER NOT NULL CHECK(attempt > 0),
          version INTEGER NOT NULL CHECK(version > 0),
          state TEXT NOT NULL CHECK(state IN ('queued','working','completed','failed','stopped')),
          updated_at TEXT NOT NULL,
          error TEXT,
          turn_id TEXT NOT NULL UNIQUE,
          PRIMARY KEY(message_id,agent_id)
        );
        CREATE TABLE IF NOT EXISTS discussion_reaction (
          id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          message_id TEXT NOT NULL,
          principal_id TEXT,
          agent_id TEXT,
          reaction TEXT NOT NULL CHECK (reaction IN ('\uD83D\uDC4D','\uD83D\uDC4E','\uD83D\uDC40','\u2705','\uD83D\uDE48','\uD83D\uDE42')),
          author_json TEXT NOT NULL DEFAULT '{"principalId":null,"login":null,"displayName":null,"avatarUrl":null}',
          CHECK (principal_id IS NULL OR agent_id IS NULL),
          FOREIGN KEY(workspace_id,message_id) REFERENCES workspace_discussion_message(workspace_id,id) ON DELETE CASCADE,
          UNIQUE(message_id, principal_id, reaction),
          UNIQUE(message_id, agent_id, reaction)
        );
        CREATE INDEX IF NOT EXISTS discussion_reaction_workspace ON discussion_reaction(workspace_id);
        CREATE INDEX IF NOT EXISTS discussion_reaction_sample ON discussion_reaction(message_id,reaction,id);
        CREATE TABLE IF NOT EXISTS workspace_discussion_conversation (
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          id TEXT NOT NULL,
          name TEXT,
          first_message_id TEXT,
          first_principal_id TEXT,
          first_client_message_id TEXT,
          created_at TEXT NOT NULL,
          deleted_at TEXT,
          PRIMARY KEY(workspace_id,id)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS workspace_discussion_creation_retry ON workspace_discussion_conversation(workspace_id,first_principal_id,first_client_message_id);
""",
        // pr_monitor (0085, 0089, 0118, 0119): the PR monitors with the emit baseline and the
        // case-insensitive one-per-agent and one-per-workspace identities.
        """
        CREATE TABLE IF NOT EXISTS pr_monitor (
          monitor_id      TEXT PRIMARY KEY,
          workspace_id    TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          agent_id        TEXT NOT NULL REFERENCES agent_session(id) ON DELETE CASCADE,
          repo_owner      TEXT NOT NULL,
          repo_name       TEXT NOT NULL,
          pr_number       INTEGER NOT NULL,
          state           TEXT NOT NULL CHECK (state IN ('active', 'completed', 'cancelled')),
          last_snapshot   TEXT,
          pending_changes TEXT,
          pending_since   TEXT,
          last_change_at  TEXT,
          last_polled_at  TEXT,
          last_error      TEXT,
          created_at      TEXT NOT NULL,
          updated_at      TEXT NOT NULL,
          baseline_snapshot TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pr_monitor_workspace ON pr_monitor(workspace_id);
        CREATE INDEX IF NOT EXISTS idx_pr_monitor_agent ON pr_monitor(agent_id);
        CREATE INDEX IF NOT EXISTS idx_pr_monitor_state ON pr_monitor(state);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_pr_monitor_identity
          ON pr_monitor(agent_id, repo_owner COLLATE NOCASE, repo_name COLLATE NOCASE, pr_number)
          WHERE state = 'active';
        CREATE UNIQUE INDEX IF NOT EXISTS idx_pr_monitor_workspace_identity
          ON pr_monitor(workspace_id, repo_owner COLLATE NOCASE, repo_name COLLATE NOCASE, pr_number)
          WHERE state = 'active';
""",
        // pull_request_workspace (0161): PR <-> workspace links behind workspace.findByPullRequest,
        // recorded by triggers on every PR snapshot write (no backfill, as intentd). json_extract
        // replaces intentd's ->> so SQLite readers older than 3.38 can still open the schema.
        """
        CREATE TABLE IF NOT EXISTS pull_request_workspace (
          pr_key       TEXT NOT NULL,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          source       TEXT NOT NULL CHECK (source IN ('workspace', 'git_root')),
          linked_at    TEXT NOT NULL,
          PRIMARY KEY (pr_key, workspace_id)
        );

        CREATE INDEX idx_pull_request_workspace_workspace
          ON pull_request_workspace(workspace_id);

        CREATE TABLE IF NOT EXISTS pull_request_workspace_candidate (
          url          TEXT,
          workspace_id TEXT NOT NULL,
          source       TEXT NOT NULL
        );

        CREATE TRIGGER pull_request_workspace_candidate_record
        BEFORE INSERT ON pull_request_workspace_candidate
        BEGIN
          INSERT OR IGNORE INTO pull_request_workspace (pr_key, workspace_id, source, linked_at)
          SELECT k, NEW.workspace_id, NEW.source, strftime('%Y-%m-%dT%H:%M:%fZ', 'now') FROM (
            SELECT CASE WHEN s LIKE 'www.%' THEN substr(s, 5) ELSE s END AS k FROM (
              SELECT CASE
                WHEN l LIKE 'https://%' THEN substr(l, 9)
                WHEN l LIKE 'http://%' THEN substr(l, 8)
                END AS s
              FROM (SELECT rtrim(lower(trim(NEW.url)), '/') AS l)
            )
          ) WHERE k IS NOT NULL
            AND length(k) - length(replace(k, '/', '')) = 4
            AND substr(k, 1, 1) <> '/'
            AND instr(k, '//') = 0
            AND instr(k, '@') = 0
            AND instr(k, '?') = 0
            AND instr(k, '#') = 0
            AND rtrim(k, '0123456789') GLOB '*/pull/'
            AND k NOT GLOB '*/pull/'
            AND k NOT GLOB '*/pull/0*';
          SELECT RAISE(IGNORE);
        END;

        CREATE TRIGGER pull_request_workspace_from_workspace_insert
        AFTER INSERT ON workspace
        WHEN NEW.is_remote = 0
        BEGIN
          INSERT INTO pull_request_workspace_candidate (url, workspace_id, source)
          SELECT u, NEW.id, 'workspace' FROM (
            SELECT NEW.pr_url AS u
            UNION ALL
            SELECT CASE WHEN json_valid(NEW.active_pull_request)
              THEN json_extract(NEW.active_pull_request, '$.url') END
            UNION ALL
            SELECT json_extract(je.value, '$.url') FROM json_each(
              CASE WHEN json_valid(NEW.pull_requests) AND json_type(NEW.pull_requests) = 'array'
                THEN NEW.pull_requests ELSE '[]' END) AS je
          ) WHERE u IS NOT NULL;
        END;

        CREATE TRIGGER pull_request_workspace_from_workspace_update
        AFTER UPDATE OF pr_url, active_pull_request, pull_requests ON workspace
        WHEN NEW.is_remote = 0 AND (
          NEW.pr_url IS NOT OLD.pr_url
          OR NEW.active_pull_request IS NOT OLD.active_pull_request
          OR NEW.pull_requests IS NOT OLD.pull_requests)
        BEGIN
          INSERT INTO pull_request_workspace_candidate (url, workspace_id, source)
          SELECT u, NEW.id, 'workspace' FROM (
            SELECT NEW.pr_url AS u
            UNION ALL
            SELECT CASE WHEN json_valid(NEW.active_pull_request)
              THEN json_extract(NEW.active_pull_request, '$.url') END
            UNION ALL
            SELECT json_extract(je.value, '$.url') FROM json_each(
              CASE WHEN json_valid(NEW.pull_requests) AND json_type(NEW.pull_requests) = 'array'
                THEN NEW.pull_requests ELSE '[]' END) AS je
          ) WHERE u IS NOT NULL;
        END;

        CREATE TRIGGER pull_request_workspace_from_git_root_insert
        AFTER INSERT ON workspace_git_root
        WHEN EXISTS (SELECT 1 FROM workspace w WHERE w.id = NEW.workspace_id AND w.is_remote = 0)
        BEGIN
          INSERT INTO pull_request_workspace_candidate (url, workspace_id, source)
          SELECT u, NEW.workspace_id, 'git_root' FROM (
            SELECT NEW.pr_url AS u
            UNION ALL
            SELECT json_extract(je.value, '$.url') FROM json_each(
              CASE WHEN json_valid(NEW.pull_requests) AND json_type(NEW.pull_requests) = 'array'
                THEN NEW.pull_requests ELSE '[]' END) AS je
          ) WHERE u IS NOT NULL;
        END;

        CREATE TRIGGER pull_request_workspace_from_git_root_update
        AFTER UPDATE OF pr_url, pull_requests ON workspace_git_root
        WHEN (NEW.pr_url IS NOT OLD.pr_url OR NEW.pull_requests IS NOT OLD.pull_requests)
          AND EXISTS (SELECT 1 FROM workspace w WHERE w.id = NEW.workspace_id AND w.is_remote = 0)
        BEGIN
          INSERT INTO pull_request_workspace_candidate (url, workspace_id, source)
          SELECT u, NEW.workspace_id, 'git_root' FROM (
            SELECT NEW.pr_url AS u
            UNION ALL
            SELECT json_extract(je.value, '$.url') FROM json_each(
              CASE WHEN json_valid(NEW.pull_requests) AND json_type(NEW.pull_requests) = 'array'
                THEN NEW.pull_requests ELSE '[]' END) AS je
          ) WHERE u IS NOT NULL;
        END;
""",
        // intent_app and intent_app_storage (0202): the Intent apps library and app storage.
        """
        CREATE TABLE IF NOT EXISTS intent_app (
            app_id TEXT PRIMARY KEY NOT NULL,
            record_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS intent_app_storage (
            app_id TEXT NOT NULL,
            key TEXT NOT NULL,
            value_json TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            PRIMARY KEY (app_id, key)
        );
""",
        // intent_app_audit and intent_app_secret_index (0206): the M3 audit log and the
        // non-secret index of app secret names held in the credential store.
        """
        CREATE TABLE IF NOT EXISTS intent_app_audit (
            app_id TEXT NOT NULL,
            id TEXT NOT NULL,
            at TEXT NOT NULL,
            entry_json TEXT NOT NULL,
            PRIMARY KEY (app_id, id)
        );
        CREATE TABLE IF NOT EXISTS intent_app_secret_index (
            app_id TEXT NOT NULL,
            name TEXT NOT NULL,
            pending_delete INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (app_id, name)
        );
""",
        // intent-store 0115 + 0117 + 0197 (browser tab registry, client host identity, native tabs).
        // Columns of intentd's client table on client_identity; host_client_id references it.
        """
        ALTER TABLE client_identity ADD COLUMN capabilities TEXT;
        ALTER TABLE client_identity ADD COLUMN hostname TEXT;
        ALTER TABLE client_identity ADD COLUMN pretty_hostname TEXT;
        ALTER TABLE client_identity ADD COLUMN device_kind TEXT;
        ALTER TABLE client_identity ADD COLUMN last_hello_at TEXT;
        UPDATE client_identity SET last_hello_at = last_seen WHERE last_hello_at IS NULL AND name IS NOT NULL;
        CREATE TABLE browser_tab (
          tab_id           TEXT PRIMARY KEY,
          workspace_id     TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          host_client_id   TEXT NOT NULL REFERENCES client_identity(client_id) ON DELETE CASCADE,
          url              TEXT NOT NULL,
          requested_url    TEXT,
          title            TEXT,
          owner_agent_id   TEXT,
          owner_agent_name TEXT,
          visibility       TEXT NOT NULL DEFAULT 'visible',
          emulated_width   INTEGER,
          emulated_height  INTEGER,
          created_at       TEXT NOT NULL,
          updated_at       TEXT NOT NULL,
          closed_at        TEXT,
          navigation_only  INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX idx_browser_tab_workspace_open
          ON browser_tab(workspace_id, created_at, tab_id) WHERE closed_at IS NULL;
        CREATE INDEX idx_browser_tab_host ON browser_tab(host_client_id, created_at, tab_id);
        CREATE INDEX idx_browser_tab_workspace ON browser_tab(workspace_id);
""",
        // Desktop control's durable rows (intentd keeps them under desktop.v1/ keys of its
        // settings table): remembered consent, requests, terminal Stop credentials, the outbox.
        """
        CREATE TABLE desktop_state (
          key   TEXT PRIMARY KEY,
          value TEXT NOT NULL
        );
""",
        // intent-store 0125 + 0127-0130 + 0133 + 0204 (multiplayer): guest credentials,
        // workspace and host invitations, the host membership revision, revocations and
        // identity-proof nonces. intentd's workspace_sharing_summary projection (0134) is not
        // kept: the guest counts are read live.
        """
        CREATE TABLE principal_credential (
          token_hash    TEXT PRIMARY KEY,
          principal_id  TEXT NOT NULL REFERENCES principal(id) ON DELETE CASCADE,
          created_at    TEXT NOT NULL,
          last_used_at  TEXT,
          revoked_at    TEXT
        );
        CREATE INDEX principal_credential_principal_idx ON principal_credential (principal_id);
        CREATE TABLE workspace_invite (
          id                        TEXT PRIMARY KEY,
          workspace_id              TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          secret_hash               TEXT NOT NULL UNIQUE,
          created_by_principal_id   TEXT NOT NULL REFERENCES principal(id) ON DELETE CASCADE,
          pin_github_user_id        INTEGER,
          pin_login                 TEXT,
          created_at                TEXT NOT NULL,
          expires_at                TEXT NOT NULL,
          redeemed_at               TEXT,
          redeemed_by_principal_id  TEXT REFERENCES principal(id) ON DELETE SET NULL,
          revoked_at                TEXT,
          secret                    TEXT,
          redemption_count          INTEGER NOT NULL DEFAULT 0,
          pin_identity_provider     TEXT,
          pin_instance_host         TEXT,
          pin_external_user_id      TEXT
        );
        CREATE INDEX workspace_invite_workspace_idx ON workspace_invite (workspace_id);
        CREATE INDEX workspace_invite_issuer_idx ON workspace_invite (created_by_principal_id);
        CREATE TABLE host_membership_state (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
          member_count INTEGER NOT NULL DEFAULT 0 CHECK (member_count >= 0),
          authorization_generation INTEGER NOT NULL DEFAULT 0 CHECK (authorization_generation >= 0)
        );
        INSERT INTO host_membership_state (id, member_count) SELECT 1, COUNT(*) FROM host_member;
        CREATE INDEX IF NOT EXISTS host_member_order_idx ON host_member (added_at, principal_id);
        CREATE TRIGGER host_member_no_primary_bi BEFORE INSERT ON host_member
        WHEN EXISTS (SELECT 1 FROM principal WHERE id = NEW.principal_id AND is_primary = 1)
        BEGIN
          SELECT RAISE(ABORT, 'the primary principal is already the host owner');
        END;
        CREATE TRIGGER host_member_added_ai AFTER INSERT ON host_member
        BEGIN
          UPDATE host_membership_state SET revision = revision + 1, member_count = member_count + 1 WHERE id = 1;
        END;
        CREATE TRIGGER host_member_removed_ad AFTER DELETE ON host_member
        BEGIN
          UPDATE host_membership_state SET revision = revision + 1, member_count = member_count - 1 WHERE id = 1;
        END;
        CREATE TABLE principal_revocation (
          principal_id TEXT PRIMARY KEY REFERENCES principal(id) ON DELETE CASCADE,
          generation INTEGER NOT NULL CHECK (generation > 0)
        );
        CREATE TABLE host_invite (
          id TEXT PRIMARY KEY,
          secret_hash TEXT NOT NULL UNIQUE,
          secret TEXT,
          created_by_principal_id TEXT NOT NULL REFERENCES principal(id),
          pin_identity_provider TEXT NOT NULL,
          pin_instance_host TEXT NOT NULL,
          pin_external_user_id TEXT NOT NULL,
          pin_login TEXT NOT NULL CHECK (length(trim(pin_login)) > 0),
          created_at TEXT NOT NULL,
          expires_at TEXT NOT NULL,
          redeemed_at TEXT,
          redeemed_by_principal_id TEXT REFERENCES principal(id),
          revoked_at TEXT,
          redemption_count INTEGER NOT NULL DEFAULT 0 CHECK (redemption_count IN (0, 1))
        );
        CREATE INDEX host_invite_order_idx ON host_invite (created_at, id);
        CREATE TABLE invite_nonce (
          nonce_hash TEXT PRIMARY KEY NOT NULL,
          invite_id TEXT NOT NULL,
          scope TEXT NOT NULL CHECK (scope IN ('workspace', 'host')),
          authorization_generation INTEGER NOT NULL,
          issued_at_ms INTEGER NOT NULL,
          expires_at_ms INTEGER NOT NULL,
          claimed_at_ms INTEGER
        ) WITHOUT ROWID;
        CREATE INDEX invite_nonce_invite_idx ON invite_nonce (invite_id);
""",
        // Saved review selections per root (workspace.repositorySelection.*): git_root_id '' is
        // the primary root; selection NULL never saved, 'reset', else the saved choice's JSON.
        """
        CREATE TABLE repository_selection (
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          git_root_id TEXT NOT NULL,
          selection_revision INTEGER NOT NULL DEFAULT 1,
          selection TEXT,
          PRIMARY KEY (workspace_id, git_root_id)
        );
""",
        // The GitLab child-git helper policy per (full instance, account): off until chosen.
        """
        CREATE TABLE gitlab_child_git_policy (
          instance TEXT NOT NULL,
          account_id TEXT NOT NULL,
          enabled INTEGER NOT NULL DEFAULT 0,
          revision TEXT NOT NULL,
          PRIMARY KEY (instance, account_id)
        );
""",
        // Daemon-to-daemon remote machines. Machine side: executor credentials (token hash only),
        // one binding per credential, node invites (secret hash only). Backend side: exposed
        // machines with their lease (the token is in the secret store).
        """
        CREATE TABLE executor_credential (
          id TEXT PRIMARY KEY,
          token_hash TEXT NOT NULL UNIQUE,
          backend_id TEXT NOT NULL,
          backend_name TEXT NOT NULL,
          backend_fingerprint TEXT,
          created_at TEXT NOT NULL,
          last_used_at TEXT,
          revoked_at TEXT
        );
        CREATE TABLE executor_binding (
          credential_id TEXT PRIMARY KEY REFERENCES executor_credential(id) ON DELETE CASCADE,
          head_id TEXT NOT NULL,
          node_id TEXT NOT NULL,
          lease_id TEXT NOT NULL,
          generation TEXT NOT NULL,
          bound_at TEXT NOT NULL
        );
        CREATE TABLE node_invite (
          id TEXT PRIMARY KEY,
          secret_hash TEXT NOT NULL UNIQUE,
          label TEXT,
          created_at TEXT NOT NULL,
          expires_at TEXT NOT NULL,
          used_at TEXT,
          used_by_backend_id TEXT,
          credential_id TEXT REFERENCES executor_credential(id) ON DELETE SET NULL,
          revoked_at TEXT
        );
        CREATE TABLE exposed_machine (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          hosts_json TEXT NOT NULL,
          port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
          tc_address TEXT,
          fingerprint TEXT NOT NULL,
          credential_id TEXT NOT NULL,
          platform_json TEXT,
          capabilities_json TEXT,
          observed_at TEXT,
          state TEXT NOT NULL CHECK (state IN ('disconnected', 'unreachable', 'revoked', 'update-required')),
          added_at TEXT NOT NULL,
          last_connected_at TEXT,
          node_protocol INTEGER,
          lease_id TEXT NOT NULL,
          generation TEXT NOT NULL DEFAULT '0',
          acked_seq TEXT NOT NULL DEFAULT '0'
        );
        CREATE TABLE remote_agent (
          agent_id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL,
          node_id TEXT NOT NULL,
          lease_id TEXT NOT NULL,
          base_commit TEXT NOT NULL,
          placement_json TEXT NOT NULL,
          effective_isolation TEXT NOT NULL DEFAULT 'pending',
          placement_error_json TEXT,
          created_at TEXT NOT NULL
        );
""",
        // Remote agents' final stops (node-link.md "Final stop (nodeProtocol 9)"): not tied to the session row.
        """
        CREATE TABLE remote_final_stop (
          agent_id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL,
          machine_id TEXT NOT NULL,
          lease_id TEXT NOT NULL,
          stop_id TEXT NOT NULL,
          reason TEXT NOT NULL,
          repo_path TEXT NOT NULL,
          requested_at TEXT NOT NULL
        );
        ALTER TABLE remote_agent ADD COLUMN repo_path TEXT;
""",
        // Prepared checkout (nodeProtocol 10): the agent's submodule pins, captured at placement.
        """
        ALTER TABLE remote_agent ADD COLUMN pins_json TEXT;
""",
        // The remote agent's setup status on its machine (nodeProtocol 10).
        """
        ALTER TABLE remote_agent ADD COLUMN setup_json TEXT;
""",
        // Skills on the machine (nodeProtocol 12): the catalog the machine last reported for the agent.
        """
        ALTER TABLE remote_agent ADD COLUMN skills_json TEXT;
""",
        // Sub-agent checkouts (nodeProtocol 13): the agent whose checkout this agent works in.
        """
        ALTER TABLE remote_agent ADD COLUMN checkout_of TEXT;
""",
        // Workspace homes (nodes.md "Workspace homes", nodeProtocol 19): one home per orchestrator workspace.
        """
        CREATE TABLE IF NOT EXISTS workspace_home (
          workspace_id TEXT PRIMARY KEY,
          home_id TEXT NOT NULL,
          node_id TEXT,
          name TEXT NOT NULL,
          state TEXT NOT NULL,
          since TEXT NOT NULL,
          last_backup_at TEXT,
          backup_warning INTEGER NOT NULL DEFAULT 0
        );
""",
        // Home final stops (node-link.md "Home final stop"): durable until the machine's ack.
        """
        CREATE TABLE IF NOT EXISTS cloud_provider (
          id TEXT PRIMARY KEY,
          json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS home_stop (
          stop_id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL,
          home_id TEXT NOT NULL,
          node_id TEXT NOT NULL,
          reason TEXT NOT NULL,
          orphaned_at TEXT,
          deleted INTEGER NOT NULL DEFAULT 0,
          recorded_at TEXT NOT NULL
        );
""",
        // Cloud machines (nodes.md "Cloud machines"): a sandbox's hidden machine row and an agent's start.
        """
        ALTER TABLE exposed_machine ADD COLUMN cloud_json TEXT;
        ALTER TABLE remote_agent ADD COLUMN cloud_json TEXT;
""",
        // Cloud homes (nodes.md "Cloud homes"): a home on a cloud entry, its sandbox started lazily.
        """
        ALTER TABLE workspace_home ADD COLUMN cloud_machine_id TEXT;
""",
        // Continuous backup (nodes.md): when a home's failing backup streak began.
        """
        ALTER TABLE workspace_home ADD COLUMN backup_failing_since TEXT;
""",
        // Moving the home (nodes.md "Moving the home"): kept so a restart goes on with it.
        """
        CREATE TABLE IF NOT EXISTS home_move (
          workspace_id TEXT PRIMARY KEY,
          target_json TEXT NOT NULL,
          from_home_id TEXT NOT NULL,
          from_state TEXT NOT NULL,
          from_since TEXT NOT NULL,
          pushed INTEGER NOT NULL DEFAULT 0,
          started_at TEXT NOT NULL
        );
""",
        // A cloud home renewed after its sandbox was deleted: its notice is posted at its first open.
        """
        CREATE TABLE IF NOT EXISTS home_rebuild (
          workspace_id TEXT NOT NULL,
          home_id TEXT NOT NULL,
          from_home_id TEXT NOT NULL,
          recorded_at TEXT NOT NULL,
          PRIMARY KEY (workspace_id, home_id)
        );
""",
        // node-link.md "New machine notice": the machine of an agent's last journaled start.
        """
        ALTER TABLE remote_agent ADD COLUMN launched_on TEXT;
""",
        // intentd 0210_reserve_sender_verified: senderVerified marks a lineage message the daemon
        // composed itself; markers stored before the field was reserved are removed once.
        """
        UPDATE agent_message SET metadata = json_remove(metadata, '$.senderVerified')
        WHERE metadata LIKE '%senderVerified%' AND CASE WHEN json_valid(metadata)
          THEN json_type(metadata, '$.senderVerified') IS NOT NULL ELSE 0 END;
        UPDATE agent_queue SET payload = json_remove(payload, '$.messageMetadata.senderVerified')
        WHERE payload LIKE '%senderVerified%' AND CASE WHEN json_valid(payload)
          THEN json_type(payload, '$.messageMetadata.senderVerified') IS NOT NULL ELSE 0 END;
""",
        // intentd 0211_agent_message_search_id (3b568adbf, intent-hq/intent#10613): message search keyed
        // on an explicit search id mapped to the message's TEXT id, so a dump/restore or a table copy that
        // renumbers agent_message rowids can no longer leave a stale ctx row that blocks the next message.
        // The contentless FTS rowid is the search id; a message keeps it across content edits.
        """
        DROP TRIGGER agent_message_fts_after_insert;
        DROP TRIGGER agent_message_fts_after_delete;
        DROP TRIGGER agent_message_fts_after_update;
        DROP TRIGGER agent_message_search_ctx_after_insert;
        DROP TRIGGER agent_message_search_ctx_after_delete;
        DROP TRIGGER agent_message_search_ctx_after_update;
        DROP TABLE agent_message_search_ctx;
        DROP TABLE agent_message_fts;
        CREATE TABLE agent_message_search_ctx (
          search_id    INTEGER PRIMARY KEY,
          message_id   TEXT NOT NULL UNIQUE,
          agent_id     TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          role         TEXT NOT NULL
        );
        CREATE VIRTUAL TABLE agent_message_fts USING fts5(
          text,
          content='',
          contentless_delete=1,
          tokenize='porter unicode61'
        );
        CREATE TRIGGER agent_message_search_after_insert AFTER INSERT ON agent_message
        BEGIN
          DELETE FROM agent_message_fts WHERE rowid =
            (SELECT search_id FROM agent_message_search_ctx WHERE message_id = new.id);
          DELETE FROM agent_message_search_ctx WHERE message_id = new.id;
          INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role)
          SELECT new.id, new.agent_id, s.workspace_id, new.role
          FROM agent_session s
          WHERE s.id = new.agent_id AND new.role IN ('user', 'assistant');
          DELETE FROM agent_message_fts WHERE rowid =
            (SELECT search_id FROM agent_message_search_ctx WHERE message_id = new.id);
          INSERT INTO agent_message_fts(rowid, text)
          SELECT c.search_id, CASE
              WHEN json_valid(new.content) = 0 THEN new.content
              WHEN json_type(new.content) = 'text' THEN json_extract(new.content, '$')
              WHEN json_type(new.content) = 'array' THEN COALESCE(
                (SELECT group_concat(t, ' ') FROM (SELECT json_extract(new.content, je.fullkey || '.text') AS t
                   FROM json_each(new.content) AS je
                   WHERE json_type(new.content, je.fullkey || '.text') = 'text'
                   ORDER BY je.key)),
                '')
              ELSE json(new.content)
            END
          FROM agent_message_search_ctx c WHERE c.message_id = new.id;
        END;
        CREATE TRIGGER agent_message_search_after_delete AFTER DELETE ON agent_message
        WHEN old.role IN ('user', 'assistant')
        BEGIN
          DELETE FROM agent_message_fts WHERE rowid =
            (SELECT search_id FROM agent_message_search_ctx WHERE message_id = old.id);
          DELETE FROM agent_message_search_ctx WHERE message_id = old.id;
        END;
        CREATE TRIGGER agent_message_search_after_update
        AFTER UPDATE OF id, agent_id, role, content ON agent_message
        BEGIN
          DELETE FROM agent_message_fts WHERE rowid =
            (SELECT search_id FROM agent_message_search_ctx WHERE message_id = old.id);
          DELETE FROM agent_message_search_ctx
          WHERE message_id = old.id
            AND (old.id IS NOT new.id OR old.agent_id IS NOT new.agent_id OR old.role IS NOT new.role);
          INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role)
          SELECT new.id, new.agent_id, s.workspace_id, new.role
          FROM agent_session s
          WHERE s.id = new.agent_id AND new.role IN ('user', 'assistant')
            AND NOT EXISTS (SELECT 1 FROM agent_message_search_ctx WHERE message_id = new.id);
          DELETE FROM agent_message_fts WHERE rowid =
            (SELECT search_id FROM agent_message_search_ctx WHERE message_id = new.id);
          INSERT INTO agent_message_fts(rowid, text)
          SELECT c.search_id, CASE
              WHEN json_valid(new.content) = 0 THEN new.content
              WHEN json_type(new.content) = 'text' THEN json_extract(new.content, '$')
              WHEN json_type(new.content) = 'array' THEN COALESCE(
                (SELECT group_concat(t, ' ') FROM (SELECT json_extract(new.content, je.fullkey || '.text') AS t
                   FROM json_each(new.content) AS je
                   WHERE json_type(new.content, je.fullkey || '.text') = 'text'
                   ORDER BY je.key)),
                '')
              ELSE json(new.content)
            END
          FROM agent_message_search_ctx c WHERE c.message_id = new.id;
        END;
        INSERT INTO agent_message_search_ctx(message_id, agent_id, workspace_id, role)
        SELECT m.id, m.agent_id, s.workspace_id, m.role
        FROM agent_message m
        JOIN agent_session s ON s.id = m.agent_id
        WHERE m.role IN ('user', 'assistant')
        ORDER BY m.rowid;
        INSERT INTO agent_message_fts(rowid, text)
        SELECT c.search_id, CASE
              WHEN json_valid(m.content) = 0 THEN m.content
              WHEN json_type(m.content) = 'text' THEN json_extract(m.content, '$')
              WHEN json_type(m.content) = 'array' THEN COALESCE(
                (SELECT group_concat(t, ' ') FROM (SELECT json_extract(m.content, je.fullkey || '.text') AS t
                   FROM json_each(m.content) AS je
                   WHERE json_type(m.content, je.fullkey || '.text') = 'text'
                   ORDER BY je.key)),
                '')
              ELSE json(m.content)
            END
        FROM agent_message_search_ctx c
        JOIN agent_message m ON m.id = c.message_id;
""",
        // intentd 0213_storage_monitoring (fe875285d, §5.61): periodic volume disk-space samples and the
        // prioritized cleanup audit log. Daemon-global; excluded from workspace transfer.
        """
        CREATE TABLE IF NOT EXISTS disk_space_sample (
            sampled_at TEXT PRIMARY KEY,
            available_bytes INTEGER NOT NULL,
            total_bytes INTEGER NOT NULL,
            mount_point TEXT
        );
        CREATE TABLE IF NOT EXISTS storage_cleanup_log (
            id TEXT PRIMARY KEY,
            deleted_at TEXT NOT NULL,
            path TEXT NOT NULL,
            category TEXT NOT NULL,
            tier INTEGER NOT NULL,
            bytes_freed INTEGER NOT NULL,
            trigger TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_storage_cleanup_log_deleted_at
            ON storage_cleanup_log (deleted_at DESC);
""",
        // intentd 0212_job (5a9d6dcbc): background jobs, one row per (kind, job_key) with its schedule; times
        // are this process's wall clock in Unix ms; the lease is the in-process lease ('job.<kind>', job_key).
        """
        CREATE TABLE IF NOT EXISTS job (
            kind TEXT NOT NULL,
            job_key TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'scheduled' CHECK (state IN ('scheduled', 'dead')),
            period_ms INTEGER,
            due_at INTEGER NOT NULL,
            attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
            last_error TEXT,
            last_token INTEGER,
            last_lease_id TEXT,
            last_started_at INTEGER,
            last_finished_at INTEGER,
            payload TEXT,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (kind, job_key)
        );
        CREATE INDEX IF NOT EXISTS idx_job_due ON job (due_at) WHERE state = 'scheduled';
""",
    };

    /**
     * Splits a migration into statements: a statement ends with a line ending
     * in {@code ;}, except inside a {@code CREATE TRIGGER} body, which ends
     * with {@code END;}.
     */
    static List<String> statements(String migration) {
        var out = new ArrayList<String>();
        var current = new StringBuilder();
        boolean inTrigger = false;
        for (String line : migration.split("\n")) {
            String t = line.strip();
            if (t.isEmpty() || t.startsWith("--")) {
                continue;
            }
            current.append(line).append('\n');
            if (t.toUpperCase(Locale.ROOT).startsWith("CREATE TRIGGER")) {
                inTrigger = true;
            }
            boolean ends = inTrigger ? t.equalsIgnoreCase("END;") : t.endsWith(";");
            if (ends) {
                out.add(current.toString().strip());
                current.setLength(0);
                inTrigger = false;
            }
        }
        if (!current.toString().isBlank()) {
            out.add(current.toString().strip());
        }
        return out;
    }

    /** intentd's {@code MAX_NOTE_VERSIONS}. */
    public static final int MAX_NOTE_VERSIONS = 50;

    private final Connection db;
    private final ReentrantLock lock = new ReentrantLock();

    public Store(Path file) throws SQLException {
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
        } catch (IOException e) {
            throw new SQLException("cannot create data directory: " + e.getMessage(), e);
        }
        LegacyConversion.convertIfNeeded(file);
        boolean fresh;
        try {
            fresh = !Files.exists(file) || Files.size(file) == 0;
        } catch (IOException e) {
            fresh = false;
        }
        db = DriverManager.getConnection("jdbc:sqlite:" + file.toAbsolutePath());
        try (var st = db.createStatement()) {
            // create_database_file: a new database is created in incremental auto-vacuum mode
            // (before its first table), so freed pages can go back to the filesystem.
            if (fresh) {
                st.execute("PRAGMA auto_vacuum=INCREMENTAL");
            }
            st.execute("PRAGMA journal_mode=WAL");
            st.execute("PRAGMA synchronous=NORMAL");
            st.execute("PRAGMA temp_store=MEMORY");
            st.execute("PRAGMA foreign_keys=ON");
            st.execute("PRAGMA busy_timeout=5000");
            // intent-hq/intent#10613: SQLite keeps at most 64 MiB of WAL file after it rewinds the log, and a
            // WAL a previous run left behind is replayed and TRUNCATE-checkpointed once at open (intentd
            // 16e6647f9, 7dbc36e40). This store has one connection, so no reader starves the automatic
            // checkpoint.
            st.execute("PRAGMA journal_size_limit=67108864");
            Path wal = Path.of(file.toAbsolutePath() + "-wal");
            try {
                if (Files.exists(wal) && Files.size(wal) > 0) {
                    long started = System.nanoTime();
                    long bytes = Files.size(wal);
                    st.execute("PRAGMA wal_checkpoint(TRUNCATE)");
                    System.err.println("store: replayed and checkpointed a leftover WAL of " + bytes + " bytes in " + (System.nanoTime() - started) / 1_000_000 + " ms");
                }
            } catch (IOException e) {
                // The automatic checkpoint covers it.
            }
        }
        migrate();
    }

    /**
     * intentd's own migrations ({@link SqlxMigrations}), then the Java-only
     * tables and columns ({@link LegacyConversion#OVERLAY}), which intentd
     * never reads and which are all nullable or defaulted, so the file works in
     * both daemons.
     */
    private void migrate() throws SQLException {
        SqlxMigrations.run(db);
        LegacyConversion.overlay(db);
    }

    /**
     * The Java-only migration chain, kept to bring an old Java database up to
     * date before its conversion.
     */
    static void migrateLegacy(Connection db) throws SQLException {
        try (var st = db.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY)");
            int current = 0;
            try (ResultSet rs = st.executeQuery("SELECT COALESCE(MAX(version), 0) FROM schema_migrations")) {
                if (rs.next()) {
                    current = rs.getInt(1);
                }
            }
            // Table rebuilds drop parent tables; with foreign keys on, that would cascade-delete the
            // children. SQLite only honours this pragma outside a transaction.
            st.execute("PRAGMA foreign_keys=OFF");
            try {
                for (int v = current; v < MIGRATIONS.length; v++) {
                    db.setAutoCommit(false);
                    try {
                        for (String sql : statements(MIGRATIONS[v])) {
                            st.execute(sql);
                        }
                        try (ResultSet rs = st.executeQuery("PRAGMA foreign_key_check")) {
                            if (rs.next()) {
                                throw new SQLException("migration " + (v + 1) + " left a foreign key violation in " + rs.getString(1));
                            }
                        }
                        st.execute("INSERT INTO schema_migrations(version) VALUES (" + (v + 1) + ")");
                        db.commit();
                    } catch (SQLException e) {
                        db.rollback();
                        throw e;
                    } finally {
                        db.setAutoCommit(true);
                    }
                }
            } finally {
                st.execute("PRAGMA foreign_keys=ON");
            }
        }
    }

    @FunctionalInterface
    public interface Work<T> {
        T run(Connection db) throws SQLException;
    }

    /**
     * Runs {@code work} under the store lock without opening a transaction
     * (the same lock order as {@link #tx}, so it cannot deadlock with it).
     */
    public void locked(Runnable work) {
        lock.lock();
        try {
            work.run();
        } finally {
            lock.unlock();
        }
    }

    /** Runs {@code work} in one transaction under the store lock. */
    public <T> T tx(Work<T> work) {
        lock.lock();
        try {
            db.setAutoCommit(false);
            try {
                T result = work.run(db);
                db.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                db.rollback();
                throw e;
            } finally {
                db.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new StoreException(e);
        } finally {
            lock.unlock();
        }
    }

    public static final class StoreException extends RuntimeException {
        StoreException(SQLException cause) {
            super(cause.getMessage(), cause);
        }
    }

    // ---- workspaces ----

    /**
     * intentd's {@code WORKSPACE_COLUMNS}, in its order. Booleans and {@code
     * pr_number} are integers; the JSON columns hold JSON text.
     */
    public static final List<String> WORKSPACE_COLUMNS = List.of(
            "id",
            "title",
            "branch",
            "base_ref",
            "base_commit_sha",
            "status",
            "status_message",
            "status_image_asset_id",
            "attention",
            "path",
            "repository_path",
            "repository_owner",
            "repository_name",
            "worktree_path",
            "scope",
            "skip_worktree",
            "is_remote",
            "default_model",
            "pr_number",
            "pr_url",
            "pr_status",
            "active_pull_request",
            "pull_requests",
            "context_links",
            "archived",
            "archived_at",
            "tags",
            "created_at",
            "updated_at",
            "last_activity",
            "token_usage",
            "setup_script",
            "checkout_mode",
            "browser_client_id",
            "last_content_activity",
            "retired_at",
            "label",
            "auto_archive_disabled",
            "plain_folder",
            "work_done",
            "parent_workspace_id");

    /** One workspace row: column name to value (String, Long or null). */
    public record WorkspaceRow(Map<String, Object> cols) {
        public String str(String col) {
            return cols.get(col) instanceof String s ? s : null;
        }

        public boolean flag(String col) {
            return cols.get(col) instanceof Number n && n.longValue() != 0;
        }

        public String id() {
            return str("id");
        }

        public String title() {
            return str("title");
        }

        public String createdAt() {
            return str("created_at");
        }

        public String updatedAt() {
            return str("updated_at");
        }

        public boolean archived() {
            return flag("archived");
        }

        public List<String> tags() {
            return stringList(str("tags"));
        }

        /** A copy with some columns replaced. */
        public WorkspaceRow with(Map<String, Object> changes) {
            var next = new LinkedHashMap<>(cols);
            next.putAll(changes);
            return new WorkspaceRow(next);
        }
    }

    public void insertWorkspace(Connection c, WorkspaceRow w) throws SQLException {
        String sql = "INSERT INTO workspace("
                + String.join(",", WORKSPACE_COLUMNS)
                + ") VALUES ("
                + String.join(",", Collections.nCopies(WORKSPACE_COLUMNS.size(), "?"))
                + ")";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < WORKSPACE_COLUMNS.size(); i++) {
                ps.setObject(i + 1,
                        w.cols().get(WORKSPACE_COLUMNS.get(i)));
            }
            ps.executeUpdate();
        }
    }

    /** A full-row write of every column but {@code id}. */
    public void updateWorkspace(Connection c, WorkspaceRow w) throws SQLException {
        var cols = WORKSPACE_COLUMNS.subList(1, WORKSPACE_COLUMNS.size());
        String sql = "UPDATE workspace SET " + String.join(", ",
                cols.stream()
                    .map(col -> col + " = ?")
                    .toList())
                + " WHERE id = ?";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < cols.size(); i++) {
                ps.setObject(i + 1,
                        w.cols().get(cols.get(i)));
            }
            ps.setString(cols.size() + 1, w.id());
            ps.executeUpdate();
        }
    }

    /**
     * Deletes the row and records the id's tombstone, as intentd's {@code
     * delete_workspace}.
     */
    public boolean deleteWorkspace(Connection c, String id, String now) throws SQLException {
        String plainFolderPath = null;
        try (PreparedStatement ps = c.prepareStatement("SELECT repository_path FROM workspace WHERE id = ? AND plain_folder = 1 AND repository_path != ''")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    plainFolderPath = rs.getString(1);
                }
            }
        }
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM workspace WHERE id = ?")) {
            ps.setString(1, id);
            if (ps.executeUpdate() == 0) {
                return false;
            }
        }
        try (PreparedStatement ps = c.prepareStatement("INSERT OR REPLACE INTO deleted_workspace_id (id, deleted_at, plain_folder_path) VALUES (?, ?, ?)")) {
            ps.setString(1, id);
            ps.setString(2, now);
            ps.setString(3, plainFolderPath);
            ps.executeUpdate();
        }
        return true;
    }

    /**
     * {@code plain_folder_paths}: live plain-folder rows plus deleted ones
     * remembered on their tombstone.
     */
    public List<String> plainFolderPaths(Connection c) throws SQLException {
        try (
             PreparedStatement ps = c
                     .prepareStatement("""
                SELECT repository_path FROM workspace
                WHERE plain_folder = 1 AND repository_path IS NOT NULL AND repository_path != ''
                UNION SELECT plain_folder_path FROM deleted_workspace_id
                WHERE plain_folder_path IS NOT NULL AND plain_folder_path != ''""");
             ResultSet rs = ps.executeQuery()) {
            var out = new ArrayList<String>();
            while (rs.next()) {
                out.add(rs.getString(1));
            }
            return out;
        }
    }

    /** {@code workspace_id_ever_used}: a live row or a delete tombstone. */
    public boolean workspaceIdEverUsed(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT EXISTS(SELECT 1 FROM workspace WHERE id = ?) OR EXISTS(SELECT 1 FROM deleted_workspace_id WHERE id = ?)")) {
            ps.setString(1, id);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) != 0;
            }
        }
    }

    /**
     * The per-workspace {@code git.autoCommit} override seeded at create
     * (store-only).
     */
    /** A {@code known_repo} row in wire shape ({@code KnownRepo}). */
    public List<Map<String, Object>> listKnownRepos(Connection c) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT path, name, owner, added_at, last_used_at FROM known_repo ORDER BY last_used_at DESC");
             ResultSet rs = ps.executeQuery()) {
            var out = new ArrayList<Map<String, Object>>();
            while (rs.next()) {
                var m = new LinkedHashMap<String, Object>();
                m.put("path", rs.getString(1));
                m.put("name", rs.getString(2));
                if (rs.getString(3) != null) {
                    m.put("owner", rs.getString(3));
                }
                m.put("addedAt", rs.getString(4));
                m.put("lastUsedAt", rs.getString(5));
                out.add(m);
            }
            return out;
        }
    }

    /** {@code upsert_known_repo}: a blank name or null owner keeps the stored one. */
    public void upsertKnownRepo(Connection c, String path, String name,
            String owner, String now)
            throws SQLException {
        try (PreparedStatement ps = c
                .prepareStatement("""
                INSERT INTO known_repo (path, name, owner, added_at, last_used_at) VALUES (?,?,?,?,?)
                ON CONFLICT(path) DO UPDATE SET
                  name = CASE WHEN excluded.name != '' THEN excluded.name ELSE known_repo.name END,
                  owner = COALESCE(excluded.owner, known_repo.owner),
                  last_used_at = excluded.last_used_at""")) {
            ps.setString(1, path);
            ps.setString(2, name);
            ps.setString(3, owner);
            ps.setString(4, now);
            ps.setString(5, now);
            ps.executeUpdate();
        }
    }

    public boolean removeKnownRepo(Connection c, String path) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM known_repo WHERE path = ?")) {
            ps.setString(1, path);
            return ps.executeUpdate() > 0;
        }
    }

    /** A {@code script} row ({@code intent_core::Script}); JSON columns decoded. */
    public record ScriptDef(
            String purpose,
            String archivedAt,
            Map<String, Object> lastRun,
            String id,
            String workspaceId,
            String name,
            String command,
            String cwd,
            Map<String, String> env,
            String mode,
            String category,
            String source,
            Boolean autoStart,
            String createdAt,
            String updatedAt,
            Map<String, Object> remoteAuthor) {
        /** The wire / serde shape, in field order, absent options omitted. */
        public Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("purpose", purpose);
            if (archivedAt != null) {
                m.put("archivedAt", archivedAt);
            }
            if (lastRun != null) {
                m.put("lastRun", lastRun);
            }
            m.put("id", id);
            m.put("workspaceId", workspaceId);
            m.put("name", name);
            m.put("command", command);
            if (cwd != null) {
                m.put("cwd", cwd);
            }
            if (env != null) {
                m.put("env", env);
            }
            m.put("mode", mode);
            if (category != null) {
                m.put("category", category);
            }
            m.put("source", source);
            if (autoStart != null) {
                m.put("autoStart", autoStart);
            }
            m.put("createdAt", createdAt);
            if (updatedAt != null) {
                m.put("updatedAt", updatedAt);
            }
            if (remoteAuthor != null) {
                m.put("remoteAuthor", remoteAuthor);
            }
            return m;
        }
    }

    private static final String SCRIPT_COLUMNS = "id, workspace_id, name, command, cwd, env, mode, category, source, auto_start, created_at, updated_at, purpose, archived_at, last_run, remote_author";

    @SuppressWarnings("unchecked")
    private static ScriptDef scriptDef(ResultSet rs) throws SQLException {
        String env = rs.getString("env");
        String lastRun = rs.getString("last_run");
        String author = rs.getString("remote_author");
        Object autoStart = rs.getObject("auto_start");
        Map<String, String> envMap = null;
        if (env != null) {
            envMap = new TreeMap<>();
            for (var e : ((Map<String, Object>) Json.parse(env)).entrySet()) {
                envMap.put(e.getKey(), (String) e.getValue());
            }
            envMap = new LinkedHashMap<>(envMap);
        }
        return new ScriptDef(
                rs.getString("purpose"),
                rs.getString("archived_at"),
                lastRun == null ? null : (Map<String, Object>) Json.parse(lastRun),
                rs.getString("id"),
                rs.getString("workspace_id"),
                rs.getString("name"),
                rs.getString("command"),
                rs.getString("cwd"),
                envMap,
                rs.getString("mode"),
                rs.getString("category"),
                rs.getString("source"),
                autoStart == null ? null : ((Number) autoStart).longValue() != 0,
                rs.getString("created_at"),
                rs.getString("updated_at"),
                author == null ? null : (Map<String, Object>) Json.parse(author));
    }

    private static void bindScript(PreparedStatement ps, ScriptDef d) throws SQLException {
        ps.setString(1, d.id());
        ps.setString(2, d.workspaceId());
        ps.setString(3, d.name());
        ps.setString(4, d.command());
        ps.setString(5, d.cwd());
        ps.setString(6, d.env() == null ? null : Json.write(d.env()));
        ps.setString(7, d.mode());
        ps.setString(8, d.category());
        ps.setString(9, d.source());
        if (d.autoStart() == null) {
            ps.setNull(10, Types.INTEGER);
        } else {
            ps.setLong(10, d.autoStart() ? 1 : 0);
        }
        ps.setString(11, d.createdAt());
        ps.setString(12, d.updatedAt());
        ps.setString(13, d.purpose());
        ps.setString(14, d.archivedAt());
        ps.setString(15, d.lastRun() == null ? null : Json.write(d.lastRun()));
        ps.setString(16, d.remoteAuthor() == null ? null : Json.write(d.remoteAuthor()));
    }

    /**
     * {@code upsert_script}: insert or replace; with {@code scoped}, refuse
     * (false) an id already owned by another workspace.
     */
    public boolean upsertScript(Connection c, ScriptDef d, boolean scoped) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT OR REPLACE INTO script (" + SCRIPT_COLUMNS + ") SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,? WHERE ? = 0 OR NOT EXISTS (SELECT 1 FROM script WHERE id = ? AND workspace_id != ?)")) {
            bindScript(ps, d);
            ps.setLong(17, scoped ? 1 : 0);
            ps.setString(18, d.id());
            ps.setString(19, d.workspaceId());
            return ps.executeUpdate() > 0;
        }
    }

    public Optional<String> scriptWorkspace(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT workspace_id FROM script WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    /**
     * {@code get_active_script} (unarchived) or {@code get_script_in_workspace}
     * (any).
     */
    public Optional<ScriptDef> findScript(Connection c, String workspaceId, String id,
            boolean activeOnly)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT " + SCRIPT_COLUMNS + " FROM script WHERE workspace_id = ? AND id = ?" + (activeOnly ? " AND archived_at IS NULL" : ""))) {
            ps.setString(1, workspaceId);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(scriptDef(rs)) : Optional.empty();
            }
        }
    }

    /**
     * A workspace's scripts by (created_at, id); {@code archived}: null = all,
     * true / false.
     */
    public List<ScriptDef> listScripts(Connection c, String workspaceId, Boolean archived) throws SQLException {
        String filter = archived == null ? "" : archived ? " AND archived_at IS NOT NULL" : " AND archived_at IS NULL";
        try (PreparedStatement ps = c.prepareStatement("SELECT " + SCRIPT_COLUMNS + " FROM script WHERE workspace_id = ?" + filter + " ORDER BY created_at, id")) {
            ps.setString(1, workspaceId);
            var out = new ArrayList<ScriptDef>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(scriptDef(rs));
                }
            }
            return out;
        }
    }

    public boolean removeScript(Connection c, String workspaceId, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM script WHERE id = ? AND workspace_id = ?")) {
            ps.setString(1, id);
            ps.setString(2, workspaceId);
            return ps.executeUpdate() > 0;
        }
    }

    public boolean setScriptArchivedAt(Connection c, String workspaceId, String id,
            String archivedAt)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE script SET archived_at = ? WHERE workspace_id = ? AND id = ?")) {
            ps.setString(1, archivedAt);
            ps.setString(2, workspaceId);
            ps.setString(3, id);
            return ps.executeUpdate() > 0;
        }
    }

    public boolean scriptsInitialized(Connection c, String workspaceId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT scripts_initialized FROM workspace WHERE id = ?")) {
            ps.setString(1, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) != 0;
            }
        }
    }

    /**
     * {@code bootstrap_scripts}: claim the workspace's one-time initialization,
     * then insert; false when already claimed.
     */
    public boolean bootstrapScripts(Connection c, String workspaceId, List<ScriptDef> scripts) throws SQLException {
        if (scripts.isEmpty()) {
            return false;
        }
        try (PreparedStatement ps = c.prepareStatement("UPDATE workspace SET scripts_initialized = 1 WHERE id = ? AND scripts_initialized = 0")) {
            ps.setString(1, workspaceId);
            if (ps.executeUpdate() == 0) {
                return false;
            }
        }
        for (ScriptDef d : scripts) {
            try (PreparedStatement ps = c.prepareStatement("INSERT OR REPLACE INTO script (" + SCRIPT_COLUMNS + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
                bindScript(ps, d);
                ps.executeUpdate();
            }
        }
        return true;
    }

    // ---- script runs (script_repo.rs) ---------------------------------------------------------

    private static int update(Connection c, String sql, Object... args) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1,
                        args[i] instanceof Boolean b ? (b ? 1L : 0L) : args[i]);
            }
            return ps.executeUpdate();
        }
    }

    /** {@code admit_script_run}: false for an unknown script. */
    public boolean admitScriptRun(Connection c, String ws, String id,
            String token)
            throws SQLException {
        return update(c, "UPDATE script SET pending_run_id = ?, latest_run_id = ?, latest_run_result = NULL, pending_started_at = NULL, was_running = CASE WHEN mode = 'command' THEN 1 ELSE was_running END WHERE workspace_id = ? AND id = ?",
                token, token, ws, id)
                > 0;
    }

    public void startScriptRun(Connection c, String ws, String id,
            String token, String started)
            throws SQLException {
        update(c, "UPDATE script SET pending_started_at = ?, was_running = 1 WHERE workspace_id = ? AND id = ? AND pending_run_id = ?",
                started, ws, id, token);
    }

    /**
     * {@code settle_script_run}: compare-and-set on the pending token; false
     * when another run owns the row.
     */
    public boolean settleScriptRun(Connection c, String ws, String id,
            String token, Map<String, Object> result, boolean recovery)
            throws SQLException {
        String encoded = Json.write(result);
        return update(c, "UPDATE script SET last_run = CASE WHEN mode = 'command' THEN ? ELSE last_run END, latest_run_result = ?, archived_at = CASE WHEN purpose = 'oneOff' THEN coalesce(archived_at, ?) ELSE archived_at END, pending_run_id = NULL, pending_started_at = NULL, was_running = CASE WHEN ? THEN CASE WHEN mode = 'command' THEN 1 ELSE was_running END ELSE 0 END WHERE workspace_id = ? AND id = ? AND pending_run_id = ?",
                encoded, encoded, result.get("stoppedAt"), recovery, ws, id, token)
                > 0;
    }

    /** {@code pending_script_runs}: (workspace, id, token, startedAt). */
    public List<String[]> pendingScriptRuns(Connection c) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT workspace_id, id, pending_run_id, pending_started_at FROM script WHERE pending_run_id IS NOT NULL");
             ResultSet rs = ps.executeQuery()) {
            var out = new ArrayList<String[]>();
            while (rs.next()) {
                out.add(new String[] {rs.getString(1), rs.getString(2), rs.getString(3),
                        rs.getString(4)});
            }
            return out;
        }
    }

    public void setScriptWasRunning(Connection c, String ws, String id,
            boolean wasRunning)
            throws SQLException {
        update(c, "UPDATE script SET was_running = ? WHERE id = ? AND workspace_id = ?",
                wasRunning, id, ws);
    }

    public boolean setScriptAutoStart(Connection c, String ws, String id,
            Boolean autoStart, String updatedAt)
            throws SQLException {
        return update(
                c,
                "UPDATE script SET auto_start = ?, updated_at = ? WHERE id = ? AND workspace_id = ?",
                autoStart == null ? null : (Object) (autoStart ? 1L : 0L),
                updatedAt,
                id,
                ws)
                > 0;
    }

    // ---- agent sessions ------------------------------------------------------------------------

    /** Inserts one row; {@code columns} maps column names to values (in order). */
    public void insertRow(Connection c, String table, Map<String, Object> columns) throws SQLException {
        var names = String.join(", ", columns.keySet());
        var marks = String.join(",", Collections.nCopies(columns.size(), "?"));
        update(c, "INSERT INTO "
                + table
                + " ("
                + names
                + ") VALUES ("
                + marks
                + ")",
                columns.values().toArray());
    }

    /**
     * Rows of {@code sql} as column → value maps (TEXT as String, INTEGER as
     * Long).
     */
    private volatile String primaryPrincipal;

    /** {@code get_primary_principal().id} (minted by the principals migration). */
    public String primaryPrincipalId() {
        String id = primaryPrincipal;
        if (id == null) {
            id = tx(db -> {
                var r = rows(db, "SELECT id FROM principal WHERE is_primary = 1");
                return r.isEmpty() ? null : (String) r.getFirst().get("id");
            });
            primaryPrincipal = id;
        }
        return id;
    }

    private volatile String daemonId;

    /**
     * {@code daemon_id}: this daemon's persisted id (settings key {@code
     * executor.daemonId}, a JSON string), minted on first read.
     */
    public String daemonId() {
        String id = daemonId;
        if (id == null) {
            id = tx(db -> {
                exec(db, "INSERT INTO settings (key, value) VALUES ('executor.daemonId', ?) ON CONFLICT(key) DO NOTHING",
                        "\"" + UUID.randomUUID() + "\"");
                var r = rows(db, "SELECT value FROM settings WHERE key = 'executor.daemonId'");
                String raw = (String) r.getFirst().get("value");
                return raw.startsWith("\"") && raw.endsWith("\"") && raw.length() > 2
                        ? raw.substring(1, raw.length() - 1)
                        : null;
            });
            if (id == null) {
                throw new StoreException(new SQLException("corrupt daemon id"));
            }
            daemonId = id;
        }
        return id;
    }

    /** A {@code principal} row, or null; safe inside a running {@link #tx}. */
    public Map<String, Object> principal(String id) {
        Work<Map<String, Object>> read = db -> {
            var r = rows(db, "SELECT * FROM principal WHERE id = ?", id);
            return r.isEmpty() ? null : r.getFirst();
        };
        if (lock.isHeldByCurrentThread()) {
            try {
                return read.run(db);
            } catch (SQLException e) {
                throw new StoreException(e);
            }
        }
        return tx(read);
    }

    private static final int STMT_CACHE_MAX = 128;
    private final Map<String, PreparedStatement> stmtCache = new LinkedHashMap<>(STMT_CACHE_MAX, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Entry<String, PreparedStatement> eldest) {
            if (size() > STMT_CACHE_MAX) {
                try {
                    eldest.getValue().close();
                } catch (SQLException ignored) {
                }
                return true;
            }
            return false;
        }
    };

    private PreparedStatement cachedPrepare(String sql) throws SQLException {
        PreparedStatement ps = stmtCache.get(sql);
        if (ps != null && !ps.isClosed()) {
            return ps;
        }
        ps = db.prepareStatement(sql);
        stmtCache.put(sql, ps);
        return ps;
    }

    public List<Map<String, Object>> rows(Connection c, String sql, Object... args) throws SQLException {
        boolean cached = (c == db && lock.isHeldByCurrentThread());
        PreparedStatement ps = cached ? cachedPrepare(sql) : c.prepareStatement(sql);
        try {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                var meta = rs.getMetaData();
                int cols = meta.getColumnCount();
                String[] labels = new String[cols];
                for (int k = 0; k < cols; k++) {
                    labels[k] = meta.getColumnLabel(k + 1);
                }
                var out = new ArrayList<Map<String, Object>>();
                while (rs.next()) {
                    var row = new LinkedHashMap<String, Object>(cols * 2);
                    for (int k = 0; k < cols; k++) {
                        Object v = rs.getObject(k + 1);
                        if (v instanceof Integer n) {
                            v = n.longValue();
                        }
                        row.put(labels[k], v);
                    }
                    out.add(row);
                }
                return out;
            }
        } finally {
            if (cached) {
                ps.clearParameters();
            } else {
                ps.close();
            }
        }
    }

    /** Runs an UPDATE / DELETE; the number of changed rows. */
    public int exec(Connection c, String sql, Object... args) throws SQLException {
        if (c == db && lock.isHeldByCurrentThread()) {
            PreparedStatement ps = cachedPrepare(sql);
            try {
                for (int i = 0; i < args.length; i++) {
                    ps.setObject(i + 1,
                            args[i] instanceof Boolean b ? (b ? 1L : 0L) : args[i]);
                }
                return ps.executeUpdate();
            } finally {
                ps.clearParameters();
            }
        }
        return update(c, sql, args);
    }

    // ---- MCP -----------------------------------------------------------------------------------

    /** {@code get_mcp_oauth_token}: the raw JSON bag. */
    public Optional<String> mcpOauthToken(Connection c, String serverId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT token_bag FROM mcp_oauth_tokens WHERE server_id = ?")) {
            ps.setString(1, serverId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    public void setMcpOauthToken(Connection c, String serverId, String bag,
            String updatedAt)
            throws SQLException {
        update(c, "INSERT INTO mcp_oauth_tokens (server_id, token_bag, updated_at) VALUES (?,?,?) " + "ON CONFLICT(server_id) DO UPDATE SET token_bag = excluded.token_bag, updated_at = excluded.updated_at",
                serverId, bag, updatedAt);
    }

    public boolean deleteMcpOauthToken(Connection c, String serverId) throws SQLException {
        return update(c, "DELETE FROM mcp_oauth_tokens WHERE server_id = ?", serverId) > 0;
    }

    /** Server ids with a stored bag, in byte order. */
    public List<String> mcpOauthServerIds(Connection c) throws SQLException {
        return strings(c, "SELECT server_id FROM mcp_oauth_tokens ORDER BY server_id");
    }

    /**
     * {@code workspace_mcp_disabled_servers}: sorted; empty for an unknown
     * workspace.
     */
    public List<String> workspaceMcpDisabled(Connection c, String ws) throws SQLException {
        return strings(c, "SELECT server_id FROM workspace_mcp_disabled_server WHERE workspace_id = ? ORDER BY server_id", ws);
    }

    /**
     * Sets or clears the per-workspace disable; false when the workspace does
     * not exist.
     */
    public boolean setWorkspaceMcpDisabled(Connection c, String ws, String serverId,
            boolean disabled, String now)
            throws SQLException {
        if (strings(c, "SELECT id FROM workspace WHERE id = ?", ws).isEmpty()) {
            return false;
        }
        if (disabled) {
            update(c, "INSERT INTO workspace_mcp_disabled_server (workspace_id, server_id, created_at) VALUES (?,?,?) " + "ON CONFLICT(workspace_id, server_id) DO NOTHING",
                    ws, serverId, now);
        } else {
            update(c, "DELETE FROM workspace_mcp_disabled_server WHERE workspace_id = ? AND server_id = ?",
                    ws, serverId);
        }
        return true;
    }

    private static List<String> strings(Connection c, String sql, Object... args) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<String>();
                while (rs.next()) {
                    out.add(rs.getString(1));
                }
                return out;
            }
        }
    }

    /** {@code list_was_running_script_ids}: "ws\0id" keys. */
    public Set<String> wasRunningScripts(Connection c) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT workspace_id, id FROM script WHERE was_running = 1");
             ResultSet rs = ps.executeQuery()) {
            var out = new HashSet<String>();
            while (rs.next()) {
                out.add(rs.getString(1) + "\0" + rs.getString(2));
            }
            return out;
        }
    }

    /** The latest run token and, once settled, its result. */
    public record LatestRun(String token, Map<String, Object> result) {}

    /** {@code latest_script_run}. */
    @SuppressWarnings("unchecked")
    public Optional<LatestRun> latestScriptRun(Connection c, String ws, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT latest_run_id, pending_run_id, latest_run_result FROM script WHERE workspace_id=? AND id=? AND latest_run_id IS NOT NULL")) {
            ps.setString(1, ws);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                String token = rs.getString(1);
                String pending = rs.getString(2);
                String result = rs.getString(3);
                Map<String, Object> parsed = null;
                if (pending == null
                        && result != null
                        && Json.parse(result) instanceof Map<?, ?> m
                        && token.equals(m.get("runId"))) {
                    parsed = (Map<String, Object>) m;
                }
                return Optional.of(new LatestRun(token, parsed));
            }
        }
    }

    /** An {@code attachments} row. */
    public record Attachment(
            String id,
            String workspaceId,
            String fileName,
            String mimeType,
            long size,
            String uploadedAt,
            String storedPath) {}

    private static Attachment attachment(ResultSet rs, String prefix) throws SQLException {
        return new Attachment(
                rs.getString(prefix + "id"),
                rs.getString(prefix + "workspace_id"),
                rs.getString(prefix + "file_name"),
                rs.getString(prefix + "mime_type"),
                rs.getLong(prefix + "size"),
                rs.getString(prefix + "uploaded_at"),
                rs.getString(prefix + "stored_path"));
    }

    private static void insertAttachmentRow(Connection c, Attachment a) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO attachments (id, workspace_id, file_name, mime_type, size, uploaded_at, stored_path) VALUES (?,?,?,?,?,?,?)")) {
            ps.setString(1, a.id());
            ps.setString(2, a.workspaceId());
            ps.setString(3, a.fileName());
            ps.setString(4, a.mimeType());
            ps.setLong(5, a.size());
            ps.setString(6, a.uploadedAt());
            ps.setString(7, a.storedPath());
            ps.executeUpdate();
        }
    }

    public void insertAttachment(Connection c, Attachment a) throws SQLException {
        insertAttachmentRow(c, a);
    }

    /**
     * The row plus its key binding in one transaction, replacing a binding of
     * the same key created at or before {@code expiredBefore}; false when the
     * key is already bound (nothing inserted).
     */
    public boolean insertAttachmentWithKey(Connection c, Attachment a, String key,
            String fingerprint, String expiredBefore)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM attachment_idempotency_keys WHERE workspace_id = ? AND key = ? AND created_at <= ?")) {
            ps.setString(1, a.workspaceId());
            ps.setString(2, key);
            ps.setString(3, expiredBefore);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = c.prepareStatement("SELECT 1 FROM attachment_idempotency_keys WHERE workspace_id = ? AND key = ?")) {
            ps.setString(1, a.workspaceId());
            ps.setString(2, key);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return false;
                }
            }
        }
        insertAttachmentRow(c, a);
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO attachment_idempotency_keys (workspace_id, key, attachment_id, fingerprint, created_at) VALUES (?,?,?,?,?)")) {
            ps.setString(1, a.workspaceId());
            ps.setString(2, key);
            ps.setString(3, a.id());
            ps.setString(4, fingerprint);
            ps.setString(5, a.uploadedAt());
            ps.executeUpdate();
        }
        return true;
    }

    public Optional<Attachment> findAttachment(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT * FROM attachments WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(attachment(rs, "")) : Optional.empty();
            }
        }
    }

    /** A live key binding: its fingerprint and the attachment. */
    public record KeyBinding(String fingerprint, Attachment attachment) {}

    public Optional<KeyBinding> findAttachmentByKey(Connection c, String workspaceId, String key,
            String expiredBefore)
            throws SQLException {
        try (PreparedStatement ps = c
                .prepareStatement("""
                SELECT k.fingerprint AS k_fingerprint, a.* FROM attachment_idempotency_keys k
                JOIN attachments a ON a.id = k.attachment_id
                WHERE k.workspace_id = ? AND k.key = ? AND k.created_at > ?""")) {
            ps.setString(1, workspaceId);
            ps.setString(2, key);
            ps.setString(3, expiredBefore);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(new KeyBinding(rs.getString("k_fingerprint"), attachment(rs, ""))) : Optional.empty();
            }
        }
    }

    public int sweepExpiredAttachmentKeys(Connection c, String expiredBefore) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM attachment_idempotency_keys WHERE created_at <= ?")) {
            ps.setString(1, expiredBefore);
            return ps.executeUpdate();
        }
    }

    /** A {@code workspace_git_root} row as column → value. */
    public record GitRootRow(Map<String, Object> cols) {
        public String str(String col) {
            return cols.get(col) instanceof String s ? s : null;
        }
    }

    private static final List<String> GIT_ROOT_COLUMNS = List.of(
            "id",
            "workspace_id",
            "path",
            "source",
            "repo_owner",
            "repo_name",
            "registered_by_agent_ids",
            "registered_commit_sha",
            "pr_number",
            "pr_url",
            "pr_status",
            "pull_requests",
            "created_at",
            "updated_at");

    private static GitRootRow gitRoot(ResultSet rs) throws SQLException {
        var m = new LinkedHashMap<String, Object>();
        for (String col : GIT_ROOT_COLUMNS) {
            Object v = rs.getObject(col);
            m.put(col, v instanceof Integer n ? Long.valueOf(n) : v);
        }
        return new GitRootRow(m);
    }

    public List<GitRootRow> listGitRoots(Connection c, String workspaceId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT " + String.join(",", GIT_ROOT_COLUMNS) + " FROM workspace_git_root WHERE workspace_id = ? ORDER BY created_at")) {
            ps.setString(1, workspaceId);
            var out = new ArrayList<GitRootRow>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(gitRoot(rs));
                }
            }
            return out;
        }
    }

    public Optional<GitRootRow> findGitRoot(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT " + String.join(",", GIT_ROOT_COLUMNS) + " FROM workspace_git_root WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(gitRoot(rs)) : Optional.empty();
            }
        }
    }

    /**
     * The per-workspace {@code git.autoCommit} override, or null when unset (or
     * no such workspace).
     */
    public Boolean autoCommitEnabled(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT auto_commit_enabled FROM workspace WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                int v = rs.getInt(1);
                return rs.wasNull() ? null : v != 0;
            }
        }
    }

    public void setAutoCommitEnabled(Connection c, String id, Boolean enabled) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE workspace SET auto_commit_enabled = ? WHERE id = ?")) {
            if (enabled == null) {
                ps.setNull(1, Types.INTEGER);
            } else {
                ps.setInt(1, enabled ? 1 : 0);
            }
            ps.setString(2, id);
            ps.executeUpdate();
        }
    }

    public boolean branchAutoGenerated(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT branch_auto_generated FROM workspace WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) != 0;
            }
        }
    }

    public void setBranchAutoGenerated(Connection c, String id, boolean auto) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE workspace SET branch_auto_generated = ? WHERE id = ?")) {
            ps.setInt(1, auto ? 1 : 0);
            ps.setString(2, id);
            ps.executeUpdate();
        }
    }

    /**
     * A home call on a machine (nodeProtocol 19): the workspace this daemon does
     * not have, as a row whose checkout is the home checkout.
     */
    public static final ScopedValue<WorkspaceRow> HOME_ROW = ScopedValue.newInstance();

    public Optional<WorkspaceRow> findWorkspace(Connection c, String id) throws SQLException {
        if (HOME_ROW.isBound() && id != null && id.equals(HOME_ROW.get().str("id"))) {
            return Optional.of(HOME_ROW.get());
        }
        try (PreparedStatement ps = c.prepareStatement("SELECT " + String.join(",", WORKSPACE_COLUMNS) + " FROM workspace WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(workspace(rs)) : Optional.empty();
            }
        }
    }

    public List<WorkspaceRow> listWorkspaces(Connection c, boolean includeArchived) throws SQLException {
        return listWorkspacesPage(c, includeArchived, false, null, null, Long.MAX_VALUE);
    }

    /**
     * intentd's {@code list_workspaces_page}: by {@code (created_at, id)},
     * after a keyset cursor, never the Chief row.
     */
    public List<WorkspaceRow> listWorkspacesPage(Connection c, boolean includeArchived, boolean includeRetired,
            String afterCreated, String afterId, long limit)
            throws SQLException {
        String predicate = includeArchived
                ? includeRetired ? "1 = 1 OR status = ?" : "status <> ?"
                : includeRetired ? "archived = 0 OR status = ?" : "archived = 0 AND status <> ?";
        String keyset = afterCreated != null ? " AND (created_at > ? OR (created_at = ? AND id > ?))" : "";
        String sql = "SELECT "
                + String.join(",", WORKSPACE_COLUMNS)
                + " FROM workspace WHERE id <> ? AND ("
                + predicate
                + ")"
                + keyset
                + " ORDER BY created_at, id LIMIT ?";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            int i = 1;
            ps.setString(i++, "__chief__");
            ps.setString(i++, "Retired");
            if (afterCreated != null) {
                ps.setString(i++, afterCreated);
                ps.setString(i++, afterCreated);
                ps.setString(i++, afterId);
            }
            ps.setLong(i, limit);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<WorkspaceRow>();
                while (rs.next()) {
                    out.add(workspace(rs));
                }
                return out;
            }
        }
    }

    /** {@code max_note_updated_at}. */
    public Optional<String> maxNoteUpdatedAt(Connection c, String workspaceId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT MAX(updated_at) FROM note WHERE workspace_id = ?")) {
            ps.setString(1, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.ofNullable(rs.getString(1)) : Optional.empty();
            }
        }
    }

    private static WorkspaceRow workspace(ResultSet rs) throws SQLException {
        var cols = new LinkedHashMap<String, Object>();
        for (String col : WORKSPACE_COLUMNS) {
            Object v = rs.getObject(col);
            cols.put(col,
                    v instanceof Integer n ? (Object) n.longValue() : v);
        }
        return new WorkspaceRow(cols);
    }

    // ---- notes ----

    public record NoteRow(
            String id,
            String workspaceId,
            String title,
            String content,
            String contentType,
            List<String> tags,
            boolean isPinned,
            boolean isArchived,
            boolean isDefault,
            String parentId,
            String visibility,
            String taskJson,
            long rev,
            String createdAt,
            String updatedAt) {}

    public void insertNote(Connection c, NoteRow n) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO note(id,workspace_id,title,content,content_type,tags,is_pinned,is_archived,is_default,parent_id,visibility,task_json,rev,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            ps.setString(3, n.title());
            ps.setString(4, n.content());
            ps.setString(5, n.contentType());
            ps.setString(6, Json.write(n.tags()));
            ps.setInt(7, n.isPinned() ? 1 : 0);
            ps.setInt(8, n.isArchived() ? 1 : 0);
            ps.setInt(9, n.isDefault() ? 1 : 0);
            ps.setString(10, n.parentId());
            ps.setString(11, n.visibility());
            ps.setString(12, n.taskJson());
            ps.setLong(13, n.rev());
            ps.setString(14, n.createdAt());
            ps.setString(15, n.updatedAt());
            ps.executeUpdate();
        }
    }

    public void updateNote(Connection c, NoteRow n) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE note SET title=?, content=?, tags=?, rev=?, updated_at=? WHERE workspace_id=? AND id=?")) {
            ps.setString(1, n.title());
            ps.setString(2, n.content());
            ps.setString(3, Json.write(n.tags()));
            ps.setLong(4, n.rev());
            ps.setString(5, n.updatedAt());
            ps.setString(6, n.workspaceId());
            ps.setString(7, n.id());
            ps.executeUpdate();
        }
    }

    /** A note-version author ({@code NoteVersionAuthor}). */
    public record VersionAuthor(String id, String name, String type) {
        /**
         * intentd's {@code system_version_author}: daemon-internal writes such
         * as the spec seed.
         */
        public static final VersionAuthor SYSTEM = new VersionAuthor("system", "intentd", "system");

        /**
         * intentd's {@code user_version_author}: writes over the wire with no
         * agent caller.
         */
        public static final VersionAuthor USER = new VersionAuthor("user", "User", "user");
    }

    /**
     * Appends a snapshot of {@code n} (title, content, post-write rev) as the
     * next version, stamped with {@code author}, and prunes to the newest
     * {@link #MAX_NOTE_VERSIONS}. Returns its {@code v}.
     */
    public long appendNoteVersion(Connection c, NoteRow n, String date,
            VersionAuthor author)
            throws SQLException {
        long v;
        try (PreparedStatement ps = c.prepareStatement("SELECT COALESCE(MAX(v), 0) + 1 FROM note_version WHERE note_id=? AND workspace_id=?")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                v = rs.getLong(1);
            }
        }
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO note_version (note_id, workspace_id, v, date, author_id, author_name, author_type, title, content, rev) VALUES (?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            ps.setLong(3, v);
            ps.setString(4, date);
            ps.setString(5, author.id());
            ps.setString(6, author.name());
            ps.setString(7, author.type());
            ps.setString(8, n.title());
            ps.setString(9, n.content());
            ps.setLong(10, n.rev());
            ps.executeUpdate();
        }
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM note_version WHERE note_id=? AND workspace_id=? AND v <= ?")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            ps.setLong(3, v - MAX_NOTE_VERSIONS);
            ps.executeUpdate();
        }
        return v;
    }

    /**
     * A stored version; {@code content} is null and {@code contentLength} set
     * for list summaries.
     */
    public record NoteVersionRow(
            long v,
            String date,
            String authorId,
            String authorName,
            String authorType,
            String title,
            String content,
            long contentLength) {}

    /**
     * Version summaries ascending by {@code v}; {@code contentLength} is SQL
     * {@code LENGTH}, as in intentd.
     */
    public List<NoteVersionRow> listNoteVersions(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT v, date, author_id, author_name, author_type, title, LENGTH(content) FROM note_version WHERE note_id=? AND workspace_id=? ORDER BY v")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteVersionRow>();
                while (rs.next()) {
                    out.add(
                            new NoteVersionRow(
                                    rs.getLong(1),
                                    rs.getString(2),
                                    rs.getString(3),
                                    rs.getString(4),
                                    rs.getString(5),
                                    rs.getString(6),
                                    null,
                                    rs.getLong(7)));
                }
                return out;
            }
        }
    }

    public Optional<NoteVersionRow> findNoteVersion(Connection c, String workspaceId, String noteId,
            long v)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT v, date, author_id, author_name, author_type, title, content FROM note_version WHERE note_id=? AND workspace_id=? AND v=?")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            ps.setLong(3, v);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                String content = rs.getString(7);
                return Optional.of(
                        new NoteVersionRow(
                                rs.getLong(1),
                                rs.getString(2),
                                rs.getString(3),
                                rs.getString(4),
                                rs.getString(5),
                                rs.getString(6),
                                content,
                                content.codePointCount(0, content.length())));
            }
        }
    }

    /**
     * intentd's {@code get_note_version_content_by_rev}: the content of the
     * newest snapshot whose rev is at most {@code rev}, the base a writer at
     * that rev read.
     */
    public Optional<String> findNoteVersionContentByRev(Connection c, String workspaceId, String noteId,
            long rev)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT content FROM note_version WHERE workspace_id=? AND note_id=? AND rev IS NOT NULL AND rev <= ? ORDER BY rev DESC, v DESC LIMIT 1")) {
            ps.setString(1, workspaceId);
            ps.setString(2, noteId);
            ps.setLong(3, rev);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    /** Every stored version of a note with its content, oldest first. */
    public List<NoteVersionRow> listNoteVersionsFull(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT v, date, author_id, author_name, author_type, title, content FROM note_version WHERE note_id=? AND workspace_id=? ORDER BY v")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteVersionRow>();
                while (rs.next()) {
                    String content = rs.getString(7);
                    out.add(
                            new NoteVersionRow(
                                    rs.getLong(1),
                                    rs.getString(2),
                                    rs.getString(3),
                                    rs.getString(4),
                                    rs.getString(5),
                                    rs.getString(6),
                                    content,
                                    content.codePointCount(0, content.length())));
                }
                return out;
            }
        }
    }

    /** {computed_at, attributions_json} of a note's line attribution, if computed. */
    public Optional<String[]> findLineAttribution(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT computed_at, attributions_json FROM note_line_attribution WHERE workspace_id=? AND note_id=?")) {
            ps.setString(1, workspaceId);
            ps.setString(2, noteId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(new String[] {rs.getString(1), rs.getString(2)}) : Optional.empty();
            }
        }
    }

    public void upsertLineAttribution(Connection c, String workspaceId, String noteId,
            String computedAt, String attributionsJson)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO note_line_attribution (note_id, workspace_id, computed_at, attributions_json) VALUES (?,?,?,?) ON CONFLICT(workspace_id, note_id) DO UPDATE SET computed_at=excluded.computed_at, attributions_json=excluded.attributions_json")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            ps.setString(3, computedAt);
            ps.setString(4, attributionsJson);
            ps.executeUpdate();
        }
    }

    /** The stored result of an idempotent call, keyed by workspace and key. */
    public Optional<String> findIdempotent(Connection c, String workspaceId, String key) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT result_json FROM idempotency_key WHERE workspace_id=? AND idempotency_key=?")) {
            ps.setString(1, workspaceId);
            ps.setString(2, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    public void insertIdempotent(Connection c, String workspaceId, String key,
            String method, String resultJson, String createdAt)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO idempotency_key (workspace_id, idempotency_key, method, result_json, created_at) VALUES (?,?,?,?,?)")) {
            ps.setString(1, workspaceId);
            ps.setString(2, key);
            ps.setString(3, method);
            ps.setString(4, resultJson);
            ps.setString(5, createdAt);
            ps.executeUpdate();
        }
    }

    /**
     * Replace the stored result of an idempotency key (the final result of a
     * write).
     */
    public void updateIdempotent(Connection c, String workspaceId, String key,
            String resultJson)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE idempotency_key SET result_json = ? WHERE workspace_id = ? AND idempotency_key = ?")) {
            ps.setString(1, resultJson);
            ps.setString(2, workspaceId);
            ps.setString(3, key);
            ps.executeUpdate();
        }
    }

    /**
     * intentd's full-row metadata write: title, tags, task_json, updated_at and
     * rev.
     */
    public void updateNoteMetadata(Connection c, NoteRow n) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE note SET title=?, tags=?, task_json=?, rev=?, updated_at=? WHERE workspace_id=? AND id=?")) {
            ps.setString(1, n.title());
            ps.setString(2, Json.write(n.tags()));
            ps.setString(3, n.taskJson());
            ps.setLong(4, n.rev());
            ps.setString(5, n.updatedAt());
            ps.setString(6, n.workspaceId());
            ps.setString(7, n.id());
            ps.executeUpdate();
        }
    }

    public boolean deleteNote(Connection c, String workspaceId, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM note WHERE workspace_id=? AND id=?")) {
            ps.setString(1, workspaceId);
            ps.setString(2, id);
            return ps.executeUpdate() > 0;
        }
    }

    /**
     * Finds a note by id; the well-known id {@code "spec"} addresses the
     * workspace's default note.
     */
    public Optional<NoteRow> findNote(Connection c, String workspaceId, String id) throws SQLException {
        String sql = "spec".equals(id) ? "SELECT * FROM note WHERE workspace_id=? AND (id=? OR is_default=1) ORDER BY is_default DESC LIMIT 1" : "SELECT * FROM note WHERE workspace_id=? AND id=?";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, workspaceId);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(note(rs)) : Optional.empty();
            }
        }
    }

    public List<NoteRow> listNotes(Connection c, String workspaceId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT * FROM note WHERE workspace_id=? ORDER BY is_default DESC, created_at, id")) {
            ps.setString(1, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteRow>();
                while (rs.next()) {
                    out.add(note(rs));
                }
                return out;
            }
        }
    }

    private static NoteRow note(ResultSet rs) throws SQLException {
        return new NoteRow(
                rs.getString("id"),
                rs.getString("workspace_id"),
                rs.getString("title"),
                rs.getString("content"),
                rs.getString("content_type"),
                stringList(rs.getString("tags")),
                rs.getInt("is_pinned") != 0,
                rs.getInt("is_archived") != 0,
                rs.getInt("is_default") != 0,
                rs.getString("parent_id"),
                rs.getString("visibility"),
                rs.getString("task_json"),
                rs.getLong("rev"),
                rs.getString("created_at"),
                rs.getString("updated_at"));
    }

    // ---- client identity ----

    public void touchClient(Connection c, String clientId, String name,
                            String now)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO client(id,name,first_seen,last_seen) VALUES (?,?,?,?) " + "ON CONFLICT(id) DO UPDATE SET name=COALESCE(excluded.name, client.name), last_seen=excluded.last_seen")) {
            ps.setString(1, clientId);
            ps.setString(2, name);
            ps.setString(3, now);
            ps.setString(4, now);
            ps.executeUpdate();
        }
    }

    /**
     * {@code upsert_client} for a {@code client.hello}: a re-hello replaces
     * (never merges) the name, capabilities and device triple, and stamps
     * {@code last_hello_at}.
     */
    public void helloClient(
            Connection c,
            String clientId,
            String name,
            String capabilities,
            String hostname,
            String prettyHostname,
            String deviceKind,
            String now)
            throws SQLException {
        exec(
                c,
                "INSERT INTO client(id,name,first_seen,last_seen,capabilities,hostname,pretty_hostname,device_kind,last_hello_at) " + "VALUES (?,?,?,?,COALESCE(?, '{}'),?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name, capabilities=excluded.capabilities, " + "hostname=excluded.hostname, pretty_hostname=excluded.pretty_hostname, device_kind=excluded.device_kind, " + "last_seen=excluded.last_seen, last_hello_at=excluded.last_hello_at",
                clientId,
                name,
                now,
                now,
                capabilities,
                hostname,
                prettyHostname,
                deviceKind,
                now);
    }

    private static List<String> stringList(String json) {
        var out = new ArrayList<String>();
        if (json != null && Json.parse(json) instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String s) {
                    out.add(s);
                }
            }
        }
        return out;
    }

    // ---- events ----

    /** One stored event, as intentd's {@code Event}. */
    public record EventRow(
            String id,
            String workspaceId,
            String timestamp,
            String type,
            Object actor,
            String sessionId,
            String correlationId,
            String parentEventId,
            Object metadata,
            Object data) {
        /** serde's field order for {@code Event}. */
        public Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", id);
            m.put("workspaceId", workspaceId);
            m.put("timestamp", timestamp);
            m.put("type", type);
            m.put("actor", actor);
            if (sessionId != null) {
                m.put("sessionId", sessionId);
            }
            if (correlationId != null) {
                m.put("correlationId", correlationId);
            }
            if (parentEventId != null) {
                m.put("parentEventId", parentEventId);
            }
            if (metadata != null) {
                m.put("metadata", metadata);
            }
            m.put("data", data);
            return m;
        }
    }

    public void insertEvent(
            Connection c,
            String id,
            String workspaceId,
            String timestamp,
            String type,
            Object actor,
            Object data)
            throws SQLException {
        insertEvent(c, id, workspaceId, timestamp, type, actor,
                null, data);
    }

    public void insertEvent(
            Connection c,
            String id,
            String workspaceId,
            String timestamp,
            String type,
            Object actor,
            String sessionId,
            Object data)
            throws SQLException {
        insertEvent(c, id, workspaceId, timestamp, type, actor,
                sessionId, null, data);
    }

    public void insertEvent(
            Connection c,
            String id,
            String workspaceId,
            String timestamp,
            String type,
            Object actor,
            String sessionId,
            Object metadata,
            Object data)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO event (id, workspace_id, timestamp, event_type, actor, session_id, data_json, metadata_json) VALUES (?,?,?,?,?,?,?,?)")) {
            ps.setString(1, id);
            ps.setString(2, workspaceId);
            ps.setString(3, timestamp);
            ps.setString(4, type);
            ps.setString(5, Json.write(actor));
            ps.setString(6, sessionId);
            ps.setString(7, Json.write(data));
            ps.setString(8, metadata == null ? null : Json.write(metadata));
            ps.executeUpdate();
        }
    }

    /**
     * intentd's {@code EventQuery}: every field optional; {@code since} is
     * inclusive; rows come newest first ({@code timestamp DESC, id DESC}).
     */
    public record EventQuery(
            String workspaceId,
            List<String> types,
            String typePrefix,
            String actorType,
            String actorId,
            String since,
            String pathPrefix,
            Long limit,
            Long offset) {}

    /**
     * The wire reader of an event query: {@code [principalId, desktop
     * connection epoch or null]}. Unbound (agents, in-process reads): no
     * desktop events.
     */
    public static final ScopedValue<String[]> DESKTOP_READER = ScopedValue.newInstance();

    public List<EventRow> queryEvents(Connection c, EventQuery q) throws SQLException {
        var args = new ArrayList<Object>();
        String desktop = " AND event_type NOT LIKE 'desktop:%'";
        if (DESKTOP_READER.isBound()) {
            String[] reader = DESKTOP_READER.get();
            args.add(reader[0]);
            desktop = " AND (event_type NOT LIKE 'desktop:%' OR (json_extract(metadata_json,'$.desktopPrincipalId') = ? " + "AND (json_extract(metadata_json,'$.desktopConnectionEpoch') IS NULL";
            if (reader[1] != null) {
                args.add(reader[1]);
                desktop += " OR json_extract(metadata_json,'$.desktopConnectionEpoch') = ?";
            }
            desktop += ")))";
        }
        var sql = new StringBuilder("SELECT id, workspace_id, timestamp, event_type, actor, session_id, correlation_id, parent_event_id, metadata_json, data_json FROM event WHERE 1=1" + desktop + " AND event_type NOT GLOB 'discussion:*'");
        if (q.workspaceId() != null) {
            sql.append(" AND workspace_id = ?");
            args.add(q.workspaceId());
        }
        if (q.types() != null && !q.types().isEmpty()) {
            sql.append(" AND event_type IN (")
               .append(String.join(", ", Collections.nCopies(q.types().size(), "?")))
               .append(')');
            args.addAll(q.types());
        }
        if (q.typePrefix() != null) {
            sql.append(" AND substr(event_type, 1, ?) = ?");
            args.add((long) q.typePrefix().codePointCount(0, q.typePrefix()
                    .length()));
            args.add(q.typePrefix());
        }
        if (q.actorType() != null) {
            sql.append(" AND json_extract(actor, '$.type') = ?");
            args.add(q.actorType());
        }
        if (q.actorId() != null) {
            sql.append(" AND json_extract(actor, '$.id') = ?");
            args.add(q.actorId());
        }
        if (q.since() != null) {
            sql.append(" AND timestamp >= ?");
            args.add(q.since());
        }
        if (q.pathPrefix() != null) {
            String pat = q.pathPrefix()
                          .replace("\\", "\\\\")
                          .replace("%", "\\%")
                          .replace("_", "\\_")
                    + "%";
            sql.append(" AND (json_extract(data_json, '$.path') LIKE ? ESCAPE '\\' OR json_extract(data_json, '$.relativePath') LIKE ? ESCAPE '\\')");
            args.add(pat);
            args.add(pat);
        }
        sql.append(" ORDER BY timestamp DESC, id DESC");
        if (q.limit() != null) {
            sql.append(" LIMIT ?");
            args.add(q.limit());
            if (q.offset() != null) {
                sql.append(" OFFSET ?");
                args.add(q.offset());
            }
        }
        try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
            for (int i = 0; i < args.size(); i++) {
                ps.setObject(i + 1, args.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<EventRow>();
                while (rs.next()) {
                    String metadata = rs.getString("metadata_json");
                    out.add(
                            new EventRow(
                                    rs.getString("id"),
                                    rs.getString("workspace_id"),
                                    rs.getString("timestamp"),
                                    rs.getString("event_type"),
                                    Json.parse(rs.getString("actor")),
                                    rs.getString("session_id"),
                                    rs.getString("correlation_id"),
                                    rs.getString("parent_event_id"),
                                    metadata == null ? null : Json.parse(metadata),
                                    Json.parse(rs.getString("data_json"))));
                }
                return out;
            }
        }
    }

    // ---- settings (SQLite-backed keys) ----

    public Optional<String> getSetting(Connection c, String key) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT value FROM settings WHERE key = ?")) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    public void setSetting(Connection c, String key, String json) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value")) {
            ps.setString(1, key);
            ps.setString(2, json);
            ps.executeUpdate();
        }
    }

    public void deleteSetting(Connection c, String key) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM settings WHERE key = ?")) {
            ps.setString(1, key);
            ps.executeUpdate();
        }
    }

    // ---- note search (note_search_repo) ----

    /**
     * A hit's place in the ranked order (adjusted rank ascending, {@code
     * updatedAt} descending, then workspace and note id ascending).
     */
    public record NoteFtsCursor(double rank, String updatedAt, String workspaceId,
            String noteId) {}

    /** A winning note and the text for its preview; lower rank is better. */
    public record NoteFtsMatch(
            String noteId,
            String workspaceId,
            String title,
            String content,
            List<String> tags,
            String updatedAt,
            boolean archived,
            boolean workspaceArchived,
            double rank) {}

    /**
     * {@code NoteFtsOptions} without the multiplayer filter and per-workspace
     * cap.
     */
    public record NoteFtsOptions(String workspaceId, String preferWorkspaceId, boolean includeArchived,
            Long limit, NoteFtsCursor after) {}

    private static final String AFTER_CURSOR = "(adjusted_rank > ? OR (adjusted_rank = ? AND (updated_at < ? OR (updated_at = ? AND (workspace_id > ? OR (workspace_id = ? AND note_id > ?))))))";

    /**
     * {@code note_fts_ranked_sql}. Binds: preferred workspace, MATCH, optional
     * scope.
     */
    private static String rankedSql(NoteFtsOptions o) {
        String filters = (o.workspaceId() != null ? " AND c.workspace_id = ?" : "")
                + (o.includeArchived() ? "" : " AND c.is_archived = 0");
        return "SELECT c.note_id, c.workspace_id, c.updated_at, w.archived AS workspace_archived, bm25(note_fts, 5.0, 1.0, 2.0) - CASE WHEN c.workspace_id = ? THEN 1.0 ELSE 0.0 END + CASE WHEN w.archived <> 0 THEN 1.0 ELSE 0.0 END AS adjusted_rank FROM note_fts JOIN note_search_ctx c ON c.search_id = note_fts.rowid JOIN workspace w ON w.id = c.workspace_id WHERE note_fts MATCH ?" + filters;
    }

    private static int bindRanked(PreparedStatement ps, String expr, NoteFtsOptions o) throws SQLException {
        int i = 1;
        ps.setString(i++, o.preferWorkspaceId());
        ps.setString(i++, expr);
        if (o.workspaceId() != null) {
            ps.setString(i++, o.workspaceId());
        }
        return i;
    }

    /** {@code search_notes_fts}: the ranked winners with their bodies. */
    public List<NoteFtsMatch> searchNotesFts(Connection c, String expr, NoteFtsOptions o) throws SQLException {
        if (expr.isBlank() || (o.limit() != null && o.limit() == 0)) {
            return List.of();
        }
        String ranked = rankedSql(o);
        String candidates = o.after() != null ? "SELECT * FROM (" + ranked + ") WHERE " + AFTER_CURSOR + " ORDER BY adjusted_rank ASC, updated_at DESC, workspace_id ASC, note_id ASC LIMIT ?" : ranked + " ORDER BY adjusted_rank ASC, c.updated_at DESC, c.workspace_id ASC, c.note_id ASC LIMIT ?";
        String sql = "SELECT n.id AS note_id, n.workspace_id, n.title, n.content, n.tags, n.updated_at, n.is_archived, top.workspace_archived, top.adjusted_rank FROM (" + candidates + ") top JOIN note n ON n.id = top.note_id AND n.workspace_id = top.workspace_id ORDER BY top.adjusted_rank ASC, top.updated_at DESC, top.workspace_id ASC, top.note_id ASC";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            int i = bindRanked(ps, expr, o);
            if (o.after() != null) {
                var a = o.after();
                ps.setDouble(i++, a.rank());
                ps.setDouble(i++, a.rank());
                ps.setString(i++, a.updatedAt());
                ps.setString(i++, a.updatedAt());
                ps.setString(i++, a.workspaceId());
                ps.setString(i++, a.workspaceId());
                ps.setString(i++, a.noteId());
            }
            ps.setLong(i, o.limit() == null ? -1 : o.limit());
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteFtsMatch>();
                while (rs.next()) {
                    out.add(
                            new NoteFtsMatch(
                                    rs.getString("note_id"),
                                    rs.getString("workspace_id"),
                                    rs.getString("title"),
                                    rs.getString("content"),
                                    stringList(rs.getString("tags")),
                                    rs.getString("updated_at"),
                                    rs.getLong("is_archived") != 0,
                                    rs.getLong("workspace_archived") != 0,
                                    rs.getDouble("adjusted_rank")));
                }
                return out;
            }
        }
    }

    /** {@code note_fts_positions}: the current ranked keys of the given notes. */
    public List<NoteFtsCursor> noteFtsPositions(Connection c, String expr, NoteFtsOptions o,
            List<String[]> notes)
            throws SQLException {
        if (expr.isBlank() || notes.isEmpty()) {
            return List.of();
        }
        String sql = "SELECT note_id, workspace_id, updated_at, adjusted_rank FROM (" + rankedSql(o) + ") WHERE (workspace_id, note_id) IN (SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(?))";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            int i = bindRanked(ps, expr, o);
            ps.setString(i,
                    Json.write(notes.stream()
                                    .map(List::of)
                                    .toList()));
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteFtsCursor>();
                while (rs.next()) {
                    out.add(new NoteFtsCursor(rs.getDouble("adjusted_rank"), rs.getString("updated_at"), rs.getString("workspace_id"),
                            rs.getString("note_id")));
                }
                return out;
            }
        }
    }

    // ---- comments ----

    /**
     * One comment row. {@code anchorJson} is the {@code CommentAnchor} JSON (or
     * {@code null} for replies); {@code extra} holds the camelCase fields of
     * intentd's {@code extra_json} ({@code anchorBefore}, {@code anchorAfter},
     * {@code suggestionOriginal}, {@code suggestionProposed}, {@code
     * isOrphaned}).
     */
    public record CommentRow(
            String id,
            String threadId,
            String noteId,
            String workspaceId,
            String kind,
            String content,
            String author,
            String authorType,
            String status,
            String parentId,
            String anchorJson,
            String anchorText,
            Map<String, Object> extra,
            String createdAt,
            String updatedAt) {
        public String extraString(String key) {
            return extra.get(key) instanceof String v ? v : null;
        }

        public boolean orphaned() {
            return Boolean.TRUE.equals(extra.get("isOrphaned"));
        }
    }

    private static final String COMMENT_COLUMNS = "id, thread_id, note_id, workspace_id, kind, content, author, author_type, status, parent_id, anchor_json, anchor_text, extra_json, created_at, updated_at";

    /** Insert a comment; false when the id is taken. */
    public boolean insertComment(Connection c, CommentRow r) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT OR IGNORE INTO comment (" + COMMENT_COLUMNS + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, r.id());
            ps.setString(2, r.threadId());
            ps.setString(3, r.noteId());
            ps.setString(4, r.workspaceId());
            ps.setString(5, r.kind());
            ps.setString(6, r.content());
            ps.setString(7, r.author());
            ps.setString(8, r.authorType());
            ps.setString(9, r.status());
            ps.setString(10, r.parentId());
            ps.setString(11, r.anchorJson());
            ps.setString(12, r.anchorText());
            ps.setString(13, r.extra().isEmpty() ? null : Json.write(r.extra()));
            ps.setString(14, r.createdAt());
            ps.setString(15, r.updatedAt());
            return ps.executeUpdate() == 1;
        }
    }

    /** intentd's {@code list_comments_in_workspace}: by creation time, then id. */
    public List<CommentRow> listComments(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT " + COMMENT_COLUMNS + " FROM comment WHERE workspace_id = ? AND note_id = ? ORDER BY created_at, id")) {
            ps.setString(1, workspaceId);
            ps.setString(2, noteId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<CommentRow>();
                while (rs.next()) {
                    out.add(comment(rs));
                }
                return out;
            }
        }
    }

    /**
     * intentd's {@code delete_comment_in_note}: the deleted row's thread id, or
     * empty.
     */
    public Optional<String> deleteComment(Connection c, String workspaceId, String noteId,
            String id)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM comment WHERE workspace_id = ? AND note_id = ? AND id = ? RETURNING thread_id")) {
            ps.setString(1, workspaceId);
            ps.setString(2, noteId);
            ps.setString(3, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    /**
     * intentd's {@code set_thread_status}: every comment of the thread; rows
     * changed.
     */
    public int setThreadStatus(Connection c, String workspaceId, String threadId,
            String status, String now)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE comment SET status = ?, updated_at = ? WHERE workspace_id = ? AND thread_id = ?")) {
            ps.setString(1, status);
            ps.setString(2, now);
            ps.setString(3, workspaceId);
            ps.setString(4, threadId);
            return ps.executeUpdate();
        }
    }

    /**
     * intentd's {@code mark_comment_orphaned}: only the flag and the timestamp
     * change.
     */
    public void markCommentOrphaned(Connection c, String workspaceId, String noteId,
            String id, String now)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE comment SET extra_json = json_set(COALESCE(extra_json, '{}'), '$.isOrphaned', json('true')), updated_at = ? WHERE workspace_id = ? AND note_id = ? AND id = ?")) {
            ps.setString(1, now);
            ps.setString(2, workspaceId);
            ps.setString(3, noteId);
            ps.setString(4, id);
            ps.executeUpdate();
        }
    }

    private static CommentRow comment(ResultSet rs) throws SQLException {
        Map<String, Object> extra = Map.of();
        String json = rs.getString("extra_json");
        if (json != null) {
            try {
                if (Json.parse(json) instanceof Map<?, ?> m) {
                    var copy = new LinkedHashMap<String, Object>();
                    m.forEach((k, v) -> copy.put((String) k, v));
                    extra = copy;
                }
            } catch (ParseException e) {
                // intentd ignores an unreadable extra_json.
            }
        }
        return new CommentRow(
                rs.getString("id"),
                rs.getString("thread_id"),
                rs.getString("note_id"),
                rs.getString("workspace_id"),
                rs.getString("kind"),
                rs.getString("content"),
                rs.getString("author"),
                rs.getString("author_type"),
                rs.getString("status"),
                rs.getString("parent_id"),
                rs.getString("anchor_json"),
                rs.getString("anchor_text"),
                extra,
                rs.getString("created_at"),
                rs.getString("updated_at"));
    }

    private long pragmaLong(String pragma) throws SQLException {
        try (var st = db.createStatement();
             ResultSet rs = st.executeQuery("PRAGMA " + pragma)) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    /** {@code PRAGMA auto_vacuum}: 0 = NONE, 1 = FULL, 2 = INCREMENTAL. */
    public long autoVacuumMode() {
        lock.lock();
        try {
            return pragmaLong("auto_vacuum");
        } catch (SQLException e) {
            throw new StoreException(e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@code PRAGMA freelist_count}: freed pages not yet returned to the
     * filesystem.
     */
    public long freelistCount() {
        lock.lock();
        try {
            return pragmaLong("freelist_count");
        } catch (SQLException e) {
            throw new StoreException(e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@code activate_incremental_vacuum}: a database still in auto_vacuum NONE
     * mode (created before the mode was set) is rebuilt once by {@code VACUUM}
     * in incremental mode, then the message search index (keyed by
     * agent_message rowids, which the rebuild may renumber) is rebuilt. Null
     * when the mode was already set, else {@code [pagesBefore, pagesAfter,
     * millis]}. Run at startup before any listener serves (no transaction is
     * open: a VACUUM requirement).
     */
    public long[] activateIncrementalVacuum() {
        lock.lock();
        try {
            if (pragmaLong("auto_vacuum") != 0) {
                return null;
            }
            long before = pragmaLong("page_count");
            long started = System.nanoTime();
            try (var st = db.createStatement()) {
                st.execute("PRAGMA auto_vacuum=INCREMENTAL");
                st.execute("VACUUM");
            }
            // The message search index is keyed on an explicit search id (0211), which VACUUM keeps:
            // no rebuild is needed after the rowids renumber.
            return new long[] {before, pragmaLong("page_count"), (System.nanoTime() - started) / 1_000_000};
        } catch (SQLException e) {
            throw new StoreException(e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@code incremental_vacuum_chunk}: one bounded {@code PRAGMA
     * incremental_vacuum(N)} step under the store lock (released before
     * returning, so queued writes run between chunks). {@code maxPages} is
     * clamped to at least 1 (0 would release the whole freelist). Returns
     * {@code [pagesFreed, freelistRemaining, elapsedNanos]}.
     */
    public long[] incrementalVacuumChunk(int maxPages) {
        int pages = Math.max(1, maxPages);
        lock.lock();
        try {
            long before = pragmaLong("freelist_count");
            long started = System.nanoTime();
            try (var st = db.createStatement()) {
                // Each step of the pragma frees one page: execute() steps once (one page), while
                // executeUpdate() steps the statement to completion.
                st.executeUpdate("PRAGMA incremental_vacuum(" + pages + ")");
            }
            long elapsed = System.nanoTime() - started;
            long after = pragmaLong("freelist_count");
            return new long[] {Math.max(0, before - after), Math.max(0, after), elapsed};
        } catch (SQLException e) {
            throw new StoreException(e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws SQLException {
        lock.lock();
        try {
            for (PreparedStatement ps : stmtCache.values()) {
                try {
                    ps.close();
                } catch (SQLException ignored) {
                }
            }
            stmtCache.clear();
            db.close();
        } finally {
            lock.unlock();
        }
    }
}
