-- name: UpsertWorkspace :execrows
insert into workspaces (id, name, domain, enterprise_id, raw_json, updated_at)
values (?, ?, ?, ?, ?, ?)
on conflict(id) do update set
  name=excluded.name,
  domain=excluded.domain,
  enterprise_id=excluded.enterprise_id,
  raw_json=excluded.raw_json,
  updated_at=excluded.updated_at
where (workspaces.name is not excluded.name or
    workspaces.domain is not excluded.domain or
    workspaces.enterprise_id is not excluded.enterprise_id or
    workspaces.raw_json is not excluded.raw_json);

-- name: UpsertChannel :execrows
insert into channels (id, workspace_id, name, kind, topic, purpose, is_private, is_archived, is_shared, is_general, raw_json, updated_at)
values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
on conflict(id) do update set
  name=excluded.name,
  kind=excluded.kind,
  topic=excluded.topic,
  purpose=excluded.purpose,
  is_private=excluded.is_private,
  is_archived=excluded.is_archived,
  is_shared=excluded.is_shared,
  is_general=excluded.is_general,
  raw_json=excluded.raw_json,
  updated_at=excluded.updated_at
where channels.workspace_id = excluded.workspace_id
  and (channels.name is not excluded.name or
    channels.kind is not excluded.kind or
    channels.topic is not excluded.topic or
    channels.purpose is not excluded.purpose or
    channels.is_private is not excluded.is_private or
    channels.is_archived is not excluded.is_archived or
    channels.is_shared is not excluded.is_shared or
    channels.is_general is not excluded.is_general or
    channels.raw_json is not excluded.raw_json);

-- name: GetChannelWorkspace :one
select workspace_id from channels where id = ?;

-- name: UpsertUser :execrows
insert into users (id, workspace_id, name, real_name, display_name, title, is_bot, is_deleted, raw_json, updated_at)
values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
on conflict(id) do update set
  name=excluded.name,
  real_name=excluded.real_name,
  display_name=excluded.display_name,
  title=excluded.title,
  is_bot=excluded.is_bot,
  is_deleted=excluded.is_deleted,
  raw_json=excluded.raw_json,
  updated_at=excluded.updated_at
where users.workspace_id = excluded.workspace_id
  and (users.name is not excluded.name or
    users.real_name is not excluded.real_name or
    users.display_name is not excluded.display_name or
    users.title is not excluded.title or
    users.is_bot is not excluded.is_bot or
    users.is_deleted is not excluded.is_deleted or
    users.raw_json is not excluded.raw_json);

-- name: GetUserWorkspace :one
select workspace_id from users where id = ?;

-- name: UpsertMessage :execrows
insert into messages (
  channel_id, ts, workspace_id, user_id, subtype, client_msg_id, thread_ts, parent_user_id,
  text, normalized_text, reply_count, latest_reply, edited_ts, deleted_ts, source_rank,
  source_name, raw_json, updated_at
) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
on conflict(channel_id, ts) do update set
  workspace_id=excluded.workspace_id,
  user_id=excluded.user_id,
  subtype=excluded.subtype,
  client_msg_id=excluded.client_msg_id,
  thread_ts=excluded.thread_ts,
  parent_user_id=excluded.parent_user_id,
  text=excluded.text,
  normalized_text=excluded.normalized_text,
  reply_count=excluded.reply_count,
  latest_reply=excluded.latest_reply,
  edited_ts=excluded.edited_ts,
  deleted_ts=excluded.deleted_ts,
  source_rank=case
    when excluded.source_rank <= messages.source_rank then excluded.source_rank
    else messages.source_rank
  end,
  source_name=case
    when excluded.source_rank <= messages.source_rank then excluded.source_name
    else messages.source_name
  end,
  raw_json=case
    when excluded.source_rank <= messages.source_rank then excluded.raw_json
    else messages.raw_json
  end,
  updated_at=excluded.updated_at
where messages.workspace_id = excluded.workspace_id;

-- name: GetStoredMessage :one
select * from messages where channel_id = ? and ts = ?;

-- name: GetMessageWorkspace :one
select workspace_id from messages where channel_id = ? and ts = ?;

-- name: ActiveMessageMentions :many
select mention_type, target_id from message_mentions
where channel_id = ? and ts = ? and deleted_at is null;

-- name: TombstoneMessageMention :exec
update message_mentions
set deleted_at = ?, deletion_source = ?, deletion_reason = 'absent_from_authoritative_message_payload', updated_at = ?
where channel_id = ? and ts = ? and mention_type = ? and target_id = ? and deleted_at is null;

-- name: UpsertMessageMention :execrows
insert into message_mentions (channel_id, ts, mention_type, target_id, display_text, updated_at)
values (?, ?, ?, ?, ?, ?)
on conflict(channel_id, ts, mention_type, target_id) do update set
  display_text=excluded.display_text,
  deleted_at=null,
  deletion_source=null,
  deletion_reason=null,
  updated_at=excluded.updated_at
where (message_mentions.display_text is not excluded.display_text or
    message_mentions.deleted_at is not null or message_mentions.deletion_source is not null or message_mentions.deletion_reason is not null);

-- name: ListExistingFileMedia :many
select file_id, coalesce(media_path, '') as media_path,
       coalesce(content_sha256, '') as content_sha256, content_size,
       coalesce(fetched_at, '') as fetched_at, fetch_status, fetch_error
from message_files
where channel_id = ? and ts = ?;

-- name: InsertMessageFile :execrows
insert into message_files (
  workspace_id, channel_id, ts, file_id, user_id, name, title, mimetype, filetype,
  pretty_type, mode, size, url_private, url_private_download, permalink, is_public,
  plain_text, preview_plain_text, media_path, content_sha256, content_size, fetched_at,
  fetch_status, fetch_error, raw_json, updated_at
) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
on conflict(channel_id, ts, file_id) do update set
  workspace_id=excluded.workspace_id,
  user_id=excluded.user_id,
  name=excluded.name,
  title=excluded.title,
  mimetype=excluded.mimetype,
  filetype=excluded.filetype,
  pretty_type=excluded.pretty_type,
  mode=excluded.mode,
  size=excluded.size,
  url_private=excluded.url_private,
  url_private_download=excluded.url_private_download,
  permalink=excluded.permalink,
  is_public=excluded.is_public,
  plain_text=excluded.plain_text,
  preview_plain_text=excluded.preview_plain_text,
  media_path=excluded.media_path,
  content_sha256=excluded.content_sha256,
  content_size=excluded.content_size,
  fetched_at=excluded.fetched_at,
  fetch_status=excluded.fetch_status,
  fetch_error=excluded.fetch_error,
  deleted_at=null,
  deletion_source=null,
  deletion_reason=null,
  raw_json=excluded.raw_json,
  updated_at=excluded.updated_at
where (message_files.workspace_id is not excluded.workspace_id or
    message_files.user_id is not excluded.user_id or
    message_files.name is not excluded.name or
    message_files.title is not excluded.title or
    message_files.mimetype is not excluded.mimetype or
    message_files.filetype is not excluded.filetype or
    message_files.pretty_type is not excluded.pretty_type or
    message_files.mode is not excluded.mode or
    message_files.size is not excluded.size or
    message_files.url_private is not excluded.url_private or
    message_files.url_private_download is not excluded.url_private_download or
    message_files.permalink is not excluded.permalink or
    message_files.is_public is not excluded.is_public or
    message_files.plain_text is not excluded.plain_text or
    message_files.preview_plain_text is not excluded.preview_plain_text or
    message_files.media_path is not excluded.media_path or
    message_files.content_sha256 is not excluded.content_sha256 or
    message_files.content_size is not excluded.content_size or
    message_files.fetched_at is not excluded.fetched_at or
    message_files.fetch_status is not excluded.fetch_status or
    message_files.fetch_error is not excluded.fetch_error or
    message_files.raw_json is not excluded.raw_json or
    message_files.deleted_at is not null or message_files.deletion_source is not null or message_files.deletion_reason is not null);

-- name: UpdateFileMedia :exec
update message_files
set media_path = ?,
    content_sha256 = ?,
    content_size = ?,
    fetched_at = ?,
    fetch_status = ?,
    fetch_error = ?,
    updated_at = ?
where channel_id = ? and ts = ? and file_id = ?;

-- name: UpdateFileFetchStatus :exec
update message_files
set fetched_at = ?,
    fetch_status = ?,
    fetch_error = ?,
    updated_at = ?
where channel_id = ? and ts = ? and file_id = ?;

-- name: InsertMessageEvent :exec
insert into message_events (channel_id, ts, event_type, source_name, payload_json, created_at)
values (?, ?, ?, ?, ?, ?);

-- name: GetMessageEventHead :one
select payload_json
from message_event_heads
where channel_id = ? and ts = ? and event_type = ? and source_name = ?;

-- name: GetLatestMessageEvent :one
select e.event_type, e.payload_json, e.id,
       cast((select max(i.id) from message_events i
        where i.channel_id = e.channel_id and i.ts = e.ts and i.source_name = e.source_name) as integer) as last_id
from message_events e
where e.channel_id = ? and e.ts = ? and e.source_name = ?
order by rtrim(e.created_at, 'Z') desc, e.id desc limit 1;

-- name: UpsertMessageEventHead :exec
insert into message_event_heads (channel_id, ts, event_type, source_name, payload_json)
values (?, ?, ?, ?, ?)
on conflict(channel_id, ts, event_type, source_name) do update set
  payload_json = excluded.payload_json
where message_event_heads.payload_json is not excluded.payload_json;

-- name: MarkMessageDeleted :execrows
update messages
set deleted_ts = sqlc.arg(deletion),
    updated_at = sqlc.arg(updated_at),
    normalized_text = case
      when instr(normalized_text, '[deleted]') > 0 then normalized_text
      when trim(normalized_text) = '' then '[deleted]'
      else trim(normalized_text || ' [deleted]')
    end
where channel_id = sqlc.arg(channel_id) and ts = sqlc.arg(ts)
  and workspace_id = sqlc.arg(workspace_id)
  and (deleted_ts is not sqlc.arg(deletion) or instr(normalized_text, '[deleted]') = 0);

-- name: GetMessageSearchText :one
select normalized_text
from messages
where channel_id = ? and ts = ?;

-- name: SetSyncState :exec
insert into sync_state (source_name, entity_type, entity_id, value, updated_at)
values (?, ?, ?, ?, ?)
on conflict(source_name, entity_type, entity_id) do update set
  value=excluded.value,
  updated_at=excluded.updated_at
where sync_state.value is not excluded.value;

-- name: DeleteSyncState :exec
delete from sync_state
where source_name = ? and entity_type = ? and entity_id = ?;

-- name: DeleteAPIThreadSkipsIfNoPending :exec
delete from sync_state
where sync_state.source_name = 'api-user'
  and sync_state.entity_type = 'thread_skip'
  and sync_state.entity_id like sqlc.arg(entity_id_like)
  and not exists (
    select 1
    from sync_state as pending
    where pending.source_name = 'api-user'
      and pending.entity_type = 'thread_pending_v1'
      and json_extract(pending.entity_id, '$[0]') = sqlc.arg(workspace_id)
  );

-- name: CountSyncStateByType :one
select count(*)
from sync_state
where source_name = ? and entity_type = ?;

-- name: ArchiveCounts :one
select
  (select count(*) from workspaces) as workspaces,
  (select count(*) from channels) as channels,
  (select count(*) from users) as users,
  (select count(*) from messages) as messages;

-- name: LastSyncAt :one
select cast(coalesce(max(updated_at), '') as text) as updated_at
from sync_state
where source_name not in ('doctor', 'retention')
  and not (entity_type = 'catalog_turn_v1' and source_name in ('api-bot', 'api-user'))
  and not (entity_type = 'thread_pending_v1' and source_name in ('api-user', 'mcp'))
  and not (source_name = 'mcp' and entity_type = 'history_work_v1');

-- name: ThreadCoverageState :one
select value from sync_state where source_name = 'doctor' and entity_type = 'threads' and entity_id = 'coverage';

-- name: ListMentions :many
select m.workspace_id, mm.channel_id, mm.ts, mm.mention_type, mm.target_id, coalesce(mm.display_text, '') as display_text
from message_mentions mm
join messages m on m.channel_id = mm.channel_id and m.ts = mm.ts
where (sqlc.arg(workspace_id) = '' or m.workspace_id = sqlc.arg(workspace_id))
  and mm.deleted_at is null
  and (sqlc.arg(target) = '' or mm.target_id = sqlc.arg(target) or mm.display_text like sqlc.arg(target_like))
order by mm.ts desc
limit sqlc.arg(limit);

-- name: ListUsers :many
select workspace_id, id, name, coalesce(real_name, '') as real_name, coalesce(display_name, '') as display_name, coalesce(title, '') as title
from users
where (sqlc.arg(workspace_id) = '' or workspace_id = sqlc.arg(workspace_id))
  and (sqlc.arg(query) = '' or id = sqlc.arg(query) or name like sqlc.arg(query_like) or real_name like sqlc.arg(query_like) or display_name like sqlc.arg(query_like))
order by name asc
limit sqlc.arg(limit);

-- name: ListChannelsByKind :many
select workspace_id, id, name, kind
from channels
where (sqlc.arg(workspace_id) = '' or workspace_id = sqlc.arg(workspace_id))
  and (sqlc.arg(query) = '' or id = sqlc.arg(query) or name like sqlc.arg(query_like))
  and (sqlc.arg(kind) = '' or kind = sqlc.arg(kind))
order by name asc
limit sqlc.arg(limit);

-- name: ChannelSyncCursors :many
select c.id,
       cast(coalesce(max(case when m.ts not like 'draft:%' then m.ts end), '') as text) as latest_ts,
       cast(coalesce((
         select s.value
         from sync_state s
         where s.source_name = 'retention'
           and (
             (s.entity_type = 'channel_floor' and s.entity_id = c.workspace_id || '|' || c.id)
             or (s.entity_type = 'workspace_floor' and s.entity_id in (c.workspace_id, '*'))
           )
         order by cast(s.value as real) desc
         limit 1
       ), '') as text) as retention_floor,
       cast(exists (
         select 1
         from sync_state s
         where s.source_name = 'retention'
           and s.entity_type = 'channel_seed'
           and s.entity_id = c.workspace_id || '|' || c.id
       ) as integer) as retention_seeded
from channels c
left join messages m on m.channel_id = c.id and m.workspace_id = c.workspace_id
where c.workspace_id = sqlc.arg(workspace_id)
group by c.id, c.workspace_id
order by c.id asc;

-- name: RenameChannel :exec
update channels
set name = ?, updated_at = ?
where id = ? and workspace_id = ?;

-- name: SetChannelArchived :exec
update channels
set is_archived = ?, updated_at = ?
where id = ? and workspace_id = ?;

-- name: GetSyncState :one
select value from sync_state
where source_name = ? and entity_type = ? and entity_id = ?;

-- name: ListSyncState :many
select source_name, entity_type, entity_id, value
from sync_state
where (sqlc.arg(source_name) = '' or source_name = sqlc.arg(source_name))
  and (sqlc.arg(entity_type) = '' or entity_type = sqlc.arg(entity_type))
order by updated_at desc, entity_id asc
limit sqlc.arg(limit);
