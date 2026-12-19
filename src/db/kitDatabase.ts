import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import mysql, { Pool, ResultSetHeader, RowDataPacket } from 'mysql2/promise';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const PROJECT_ROOT = path.resolve(__dirname, '..', '..');
const DATA_DIR = path.join(PROJECT_ROOT, 'data');
export const MEDIA_ROOT = path.join(DATA_DIR, 'media');
export const MP3_ROOT = path.join(DATA_DIR, 'mp3');
export const SQLITE_DB_FILE = path.join(DATA_DIR, 'kit.db');

fs.mkdirSync(MEDIA_ROOT, { recursive: true });
fs.mkdirSync(MP3_ROOT, { recursive: true });

export type DbEngine = 'mysql' | 'sqlite';
export type UserPaymentStatus = 'pendente' | 'pago';
export type MediaKind = 'photo' | 'video';

export interface DbUserRow {
  id: number;
  name: string;
  email: string;
  phone: string;
  access_code: string;
  status: UserPaymentStatus;
  can_upload_mp3: number;
  can_use_obd2: number;
  created_at: string;
  expires_at: string;
  updated_at: string;
}

export interface AdminUserSummary {
  id: number;
  name: string;
  email: string;
  phone: string;
  accessCode: string;
  status: UserPaymentStatus;
  canUploadMp3: boolean;
  canUseObd2: boolean;
  createdAt: string;
  expiresAt: string;
  updatedAt: string;
  mediaCount: number;
  mp3Count: number;
}

export interface DbMediaRow {
  id: string;
  user_id: number;
  media_type: MediaKind;
  mime_type: string;
  file_path: string;
  formatted_date_time: string;
  camera_label: string;
  duration_sec: number | null;
  file_size_bytes: number;
  created_at: string;
}

export interface DbMp3FolderRow {
  id: string;
  user_id: number;
  name: string;
  created_at: string;
}

export interface DbMp3TrackRow {
  id: string;
  user_id: number;
  folder_id: string | null;
  title: string;
  original_filename: string;
  mime_type: string;
  file_path: string;
  file_size_bytes: number;
  created_at: string;
}

export interface DbSessionRow {
  token_hash: string;
  role: 'user' | 'admin';
  subject_id: number;
  expires_at: string;
}

export interface DbVoiceSettingsRow {
  user_id: number;
  selected_profile_id: string;
  custom_fish_reference_id: string;
  fish_audio_model: string;
  selected_system_voice_name: string | null;
  is_muted: number;
  echo_level: number;
}

export interface SqliteToMysqlMigrationReport {
  users: number;
  admins: number;
  media: number;
  mp3Folders: number;
  mp3Tracks: number;
  voiceSettings: number;
  skippedNoSqliteFile?: boolean;
}

let activeEngine: DbEngine = 'sqlite';
let sqliteDb: DatabaseSync | null = null;
let mysqlPool: Pool | null = null;
let initPromise: Promise<DbEngine> | null = null;

function isMysqlEnvConfigured(): boolean {
  const host = process.env.DB_HOST?.trim();
  const name = process.env.DB_NAME?.trim();
  const user = process.env.DB_USER?.trim();
  return Boolean(host && name && user);
}

function getSafeMysqlDbName(rawName: string): string {
  const trimmed = rawName.trim();
  if (!/^[a-zA-Z0-9_]{1,64}$/.test(trimmed)) {
    throw new Error('Nome de banco de dados MySQL inválido em DB_NAME.');
  }
  return trimmed;
}

function toIsoString(val: unknown): string {
  if (val instanceof Date) {
    return val.toISOString();
  }
  if (typeof val === 'string') {
    const trimmed = val.trim();
    // Handle MySQL DATETIME "YYYY-MM-DD HH:MM:SS" as UTC
    if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/.test(trimmed)) {
      const parsed = new Date(trimmed.replace(' ', 'T') + 'Z');
      return Number.isNaN(parsed.getTime()) ? trimmed : parsed.toISOString();
    }
    const parsed = new Date(trimmed);
    return Number.isNaN(parsed.getTime()) ? trimmed : parsed.toISOString();
  }
  return new Date().toISOString();
}

function toMySqlDatetime(isoOrDate: string | Date): string {
  const d = isoOrDate instanceof Date ? isoOrDate : new Date(isoOrDate);
  const safeDate = Number.isNaN(d.getTime()) ? new Date() : d;
  return safeDate.toISOString().slice(0, 19).replace('T', ' ');
}

function mapUserRow(raw: Record<string, unknown>): DbUserRow {
  return {
    id: Number(raw.id),
    name: String(raw.name ?? ''),
    email: String(raw.email ?? ''),
    phone: String(raw.phone ?? ''),
    access_code: String(raw.access_code ?? ''),
    status: raw.status === 'pago' ? 'pago' : 'pendente',
    can_upload_mp3: Number(raw.can_upload_mp3 ?? 0),
    can_use_obd2: Number(raw.can_use_obd2 ?? 0),
    created_at: toIsoString(raw.created_at),
    expires_at: toIsoString(raw.expires_at),
    updated_at: toIsoString(raw.updated_at),
  };
}

function mapMediaRow(raw: Record<string, unknown>): DbMediaRow {
  return {
    id: String(raw.id ?? ''),
    user_id: Number(raw.user_id),
    media_type: raw.media_type === 'video' ? 'video' : 'photo',
    mime_type: String(raw.mime_type ?? ''),
    file_path: String(raw.file_path ?? ''),
    formatted_date_time: String(raw.formatted_date_time ?? ''),
    camera_label: String(raw.camera_label ?? ''),
    duration_sec:
      raw.duration_sec === null || raw.duration_sec === undefined
        ? null
        : Number(raw.duration_sec),
    file_size_bytes: Number(raw.file_size_bytes ?? 0),
    created_at: toIsoString(raw.created_at),
  };
}

function mapMp3FolderRow(raw: Record<string, unknown>): DbMp3FolderRow {
  return {
    id: String(raw.id ?? ''),
    user_id: Number(raw.user_id),
    name: String(raw.name ?? ''),
    created_at: toIsoString(raw.created_at),
  };
}

function mapMp3TrackRow(raw: Record<string, unknown>): DbMp3TrackRow {
  return {
    id: String(raw.id ?? ''),
    user_id: Number(raw.user_id),
    folder_id:
      raw.folder_id === null || raw.folder_id === undefined
        ? null
        : String(raw.folder_id),
    title: String(raw.title ?? ''),
    original_filename: String(raw.original_filename ?? ''),
    mime_type: String(raw.mime_type ?? 'audio/mpeg'),
    file_path: String(raw.file_path ?? ''),
    file_size_bytes: Number(raw.file_size_bytes ?? 0),
    created_at: toIsoString(raw.created_at),
  };
}

function mapSessionRow(raw: Record<string, unknown>): DbSessionRow {
  return {
    token_hash: String(raw.token_hash ?? ''),
    role: raw.role === 'admin' ? 'admin' : 'user',
    subject_id: Number(raw.subject_id),
    expires_at: toIsoString(raw.expires_at),
  };
}

function mapVoiceSettingsRow(raw: Record<string, unknown>): DbVoiceSettingsRow {
  return {
    user_id: Number(raw.user_id),
    selected_profile_id: String(raw.selected_profile_id ?? 'fish_kitt_default'),
    custom_fish_reference_id: String(raw.custom_fish_reference_id ?? ''),
    fish_audio_model: String(raw.fish_audio_model ?? 's3-pro'),
    selected_system_voice_name:
      raw.selected_system_voice_name === null ||
      raw.selected_system_voice_name === undefined
        ? null
        : String(raw.selected_system_voice_name),
    is_muted: Number(raw.is_muted ?? 0),
    echo_level: Number(raw.echo_level ?? 0.25),
  };
}

function openSqliteDatabase(): DatabaseSync {
  if (sqliteDb) return sqliteDb;

  const db = new DatabaseSync(SQLITE_DB_FILE);
  db.exec('PRAGMA journal_mode = WAL;');
  db.exec('PRAGMA foreign_keys = ON;');

  db.exec(`
    CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      email TEXT NOT NULL UNIQUE COLLATE NOCASE,
      phone TEXT NOT NULL,
      access_code TEXT NOT NULL UNIQUE,
      status TEXT NOT NULL DEFAULT 'pendente' CHECK(status IN ('pendente', 'pago')),
      can_upload_mp3 INTEGER NOT NULL DEFAULT 0,
      can_use_obd2 INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      expires_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS admins (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      username TEXT NOT NULL UNIQUE COLLATE NOCASE,
      display_name TEXT NOT NULL,
      password_hash TEXT NOT NULL,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS user_media (
      id TEXT PRIMARY KEY,
      user_id INTEGER NOT NULL,
      media_type TEXT NOT NULL CHECK(media_type IN ('photo', 'video')),
      mime_type TEXT NOT NULL,
      file_path TEXT NOT NULL,
      formatted_date_time TEXT NOT NULL,
      camera_label TEXT NOT NULL,
      duration_sec INTEGER,
      file_size_bytes INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE INDEX IF NOT EXISTS idx_user_media_user_created
      ON user_media(user_id, created_at DESC);

    CREATE TABLE IF NOT EXISTS user_mp3_folders (
      id TEXT PRIMARY KEY,
      user_id INTEGER NOT NULL,
      name TEXT NOT NULL COLLATE NOCASE,
      created_at TEXT NOT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
      UNIQUE(user_id, name)
    );

    CREATE INDEX IF NOT EXISTS idx_user_mp3_folders_user
      ON user_mp3_folders(user_id, name);

    CREATE TABLE IF NOT EXISTS user_mp3_tracks (
      id TEXT PRIMARY KEY,
      user_id INTEGER NOT NULL,
      folder_id TEXT,
      title TEXT NOT NULL,
      original_filename TEXT NOT NULL,
      mime_type TEXT NOT NULL DEFAULT 'audio/mpeg',
      file_path TEXT NOT NULL,
      file_size_bytes INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
      FOREIGN KEY (folder_id) REFERENCES user_mp3_folders(id) ON DELETE SET NULL
    );

    CREATE INDEX IF NOT EXISTS idx_user_mp3_tracks_user_folder
      ON user_mp3_tracks(user_id, folder_id, created_at DESC);

    CREATE TABLE IF NOT EXISTS user_voice_settings (
      user_id INTEGER PRIMARY KEY,
      selected_profile_id TEXT NOT NULL DEFAULT 'fish_kitt_default',
      custom_fish_reference_id TEXT NOT NULL DEFAULT '',
      fish_audio_model TEXT NOT NULL DEFAULT 's3-pro',
      selected_system_voice_name TEXT,
      is_muted INTEGER NOT NULL DEFAULT 0,
      echo_level REAL NOT NULL DEFAULT 0.25,
      updated_at TEXT NOT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS sessions (
      token_hash TEXT PRIMARY KEY,
      role TEXT NOT NULL CHECK(role IN ('user', 'admin')),
      subject_id INTEGER NOT NULL,
      expires_at TEXT NOT NULL,
      created_at TEXT NOT NULL
    );
  `);

  const userCols = db.prepare('PRAGMA table_info(users)').all() as Array<{
    name: string;
  }>;
  if (!userCols.some((c) => c.name === 'can_upload_mp3')) {
    db.exec('ALTER TABLE users ADD COLUMN can_upload_mp3 INTEGER NOT NULL DEFAULT 0;');
  }
  if (!userCols.some((c) => c.name === 'can_use_obd2')) {
    db.exec('ALTER TABLE users ADD COLUMN can_use_obd2 INTEGER NOT NULL DEFAULT 0;');
  }

  sqliteDb = db;
  return db;
}

export function buildMysqlPoolFromEnv(includeDatabase = true): Pool {
  const host = process.env.DB_HOST?.trim() || 'localhost';
  const port = Number(process.env.DB_PORT || 3306);
  const database = getSafeMysqlDbName(process.env.DB_NAME?.trim() || 'Kit');
  const user = process.env.DB_USER?.trim() || '';
  const password = process.env.DB_PASSWORD ?? '';
  const parsedPoolLimit = Number(process.env.DB_POOL_LIMIT || 15);
  const connectionLimit = Number.isFinite(parsedPoolLimit)
    ? Math.min(100, Math.max(2, Math.round(parsedPoolLimit)))
    : 15;
  const sslEnabled = process.env.DB_SSL === 'true' || process.env.DB_SSL === '1';

  return mysql.createPool({
    host,
    port: Number.isFinite(port) && port > 0 ? port : 3306,
    ...(includeDatabase ? { database } : {}),
    user,
    password,
    connectTimeout: 4000,
    waitForConnections: true,
    connectionLimit,
    queueLimit: 0,
    charset: 'utf8mb4',
    enableKeepAlive: true,
    keepAliveInitialDelay: 10000,
    timezone: 'Z',
    ...(sslEnabled
      ? {
          ssl: {
            rejectUnauthorized:
              process.env.DB_SSL_REJECT_UNAUTHORIZED !== 'false',
          },
        }
      : {}),
  });
}

export async function ensureMysqlSchema(pool: Pool): Promise<void> {
  const dbName = getSafeMysqlDbName(process.env.DB_NAME?.trim() || 'Kit');

  const statements = [
    `CREATE TABLE IF NOT EXISTS \`users\` (
      \`id\` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      \`name\` VARCHAR(150) NOT NULL,
      \`email\` VARCHAR(190) NOT NULL,
      \`phone\` VARCHAR(40) NOT NULL,
      \`access_code\` CHAR(6) NOT NULL,
      \`status\` ENUM('pendente', 'pago') NOT NULL DEFAULT 'pendente',
      \`can_upload_mp3\` TINYINT(1) NOT NULL DEFAULT 0,
      \`can_use_obd2\` TINYINT(1) NOT NULL DEFAULT 0,
      \`created_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      \`expires_at\` DATETIME NOT NULL,
      \`updated_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (\`id\`),
      UNIQUE KEY \`uq_users_email\` (\`email\`),
      UNIQUE KEY \`uq_users_access_code\` (\`access_code\`),
      KEY \`idx_users_status\` (\`status\`),
      KEY \`idx_users_expires_at\` (\`expires_at\`)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,

    `CREATE TABLE IF NOT EXISTS \`admins\` (
      \`id\` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      \`username\` VARCHAR(120) NOT NULL,
      \`display_name\` VARCHAR(120) NOT NULL,
      \`password_hash\` VARCHAR(255) NOT NULL,
      \`created_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      \`updated_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (\`id\`),
      UNIQUE KEY \`uq_admins_username\` (\`username\`)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,

    `CREATE TABLE IF NOT EXISTS \`user_media\` (
      \`id\` VARCHAR(64) NOT NULL,
      \`user_id\` BIGINT UNSIGNED NOT NULL,
      \`media_type\` ENUM('photo', 'video') NOT NULL,
      \`mime_type\` VARCHAR(80) NOT NULL,
      \`file_path\` VARCHAR(255) NOT NULL,
      \`formatted_date_time\` VARCHAR(32) NOT NULL,
      \`camera_label\` VARCHAR(150) NOT NULL,
      \`duration_sec\` INT UNSIGNED NULL,
      \`file_size_bytes\` BIGINT UNSIGNED NOT NULL DEFAULT 0,
      \`created_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (\`id\`),
      KEY \`idx_user_media_user_created\` (\`user_id\`, \`created_at\` DESC),
      CONSTRAINT \`fk_user_media_user\`
        FOREIGN KEY (\`user_id\`) REFERENCES \`users\` (\`id\`)
        ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,

    `CREATE TABLE IF NOT EXISTS \`user_mp3_folders\` (
      \`id\` VARCHAR(64) NOT NULL,
      \`user_id\` BIGINT UNSIGNED NOT NULL,
      \`name\` VARCHAR(80) NOT NULL,
      \`created_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (\`id\`),
      UNIQUE KEY \`uq_user_mp3_folder_name\` (\`user_id\`, \`name\`),
      KEY \`idx_user_mp3_folders_user\` (\`user_id\`),
      CONSTRAINT \`fk_user_mp3_folders_user\`
        FOREIGN KEY (\`user_id\`) REFERENCES \`users\` (\`id\`)
        ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,

    `CREATE TABLE IF NOT EXISTS \`user_mp3_tracks\` (
      \`id\` VARCHAR(64) NOT NULL,
      \`user_id\` BIGINT UNSIGNED NOT NULL,
      \`folder_id\` VARCHAR(64) NULL,
      \`title\` VARCHAR(180) NOT NULL,
      \`original_filename\` VARCHAR(220) NOT NULL,
      \`mime_type\` VARCHAR(80) NOT NULL DEFAULT 'audio/mpeg',
      \`file_path\` VARCHAR(255) NOT NULL,
      \`file_size_bytes\` BIGINT UNSIGNED NOT NULL DEFAULT 0,
      \`created_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (\`id\`),
      KEY \`idx_user_mp3_tracks_user_folder\` (\`user_id\`, \`folder_id\`, \`created_at\` DESC),
      CONSTRAINT \`fk_user_mp3_tracks_user\`
        FOREIGN KEY (\`user_id\`) REFERENCES \`users\` (\`id\`)
        ON DELETE CASCADE,
      CONSTRAINT \`fk_user_mp3_tracks_folder\`
        FOREIGN KEY (\`folder_id\`) REFERENCES \`user_mp3_folders\` (\`id\`)
        ON DELETE SET NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,

    `CREATE TABLE IF NOT EXISTS \`user_voice_settings\` (
      \`user_id\` BIGINT UNSIGNED NOT NULL,
      \`selected_profile_id\` VARCHAR(80) NOT NULL DEFAULT 'fish_kitt_default',
      \`custom_fish_reference_id\` VARCHAR(120) NOT NULL DEFAULT '',
      \`fish_audio_model\` VARCHAR(40) NOT NULL DEFAULT 's3-pro',
      \`selected_system_voice_name\` VARCHAR(190) NULL,
      \`is_muted\` TINYINT(1) NOT NULL DEFAULT 0,
      \`echo_level\` DECIMAL(4,2) NOT NULL DEFAULT 0.25,
      \`updated_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (\`user_id\`),
      CONSTRAINT \`fk_voice_settings_user\`
        FOREIGN KEY (\`user_id\`) REFERENCES \`users\` (\`id\`)
        ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,

    `CREATE TABLE IF NOT EXISTS \`sessions\` (
      \`token_hash\` CHAR(64) NOT NULL,
      \`role\` ENUM('user', 'admin') NOT NULL,
      \`subject_id\` BIGINT UNSIGNED NOT NULL,
      \`expires_at\` DATETIME NOT NULL,
      \`created_at\` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (\`token_hash\`),
      KEY \`idx_sessions_expires_at\` (\`expires_at\`)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`,
  ];

  for (const sql of statements) {
    await pool.query(sql);
  }

  // Safe migrations if database existed from an earlier version
  const [colRows] = await pool.execute<RowDataPacket[]>(
    `SELECT COLUMN_NAME
     FROM information_schema.COLUMNS
     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'users'`,
    [dbName]
  );
  const existingCols = new Set(colRows.map((c) => String(c.COLUMN_NAME)));

  if (!existingCols.has('can_upload_mp3')) {
    await pool.query(
      'ALTER TABLE `users` ADD COLUMN `can_upload_mp3` TINYINT(1) NOT NULL DEFAULT 0 AFTER `status`'
    );
  }
  if (!existingCols.has('can_use_obd2')) {
    await pool.query(
      'ALTER TABLE `users` ADD COLUMN `can_use_obd2` TINYINT(1) NOT NULL DEFAULT 0 AFTER `can_upload_mp3`'
    );
  }
}

export async function migrateSqliteDataToMysql(
  targetPool: Pool
): Promise<SqliteToMysqlMigrationReport> {
  if (!fs.existsSync(SQLITE_DB_FILE)) {
    return {
      users: 0,
      admins: 0,
      media: 0,
      mp3Folders: 0,
      mp3Tracks: 0,
      voiceSettings: 0,
      skippedNoSqliteFile: true,
    };
  }

  const source = new DatabaseSync(SQLITE_DB_FILE);
  try {
    const users = source.prepare('SELECT * FROM users').all() as Array<Record<string, unknown>>;
    const admins = source.prepare('SELECT * FROM admins').all() as Array<Record<string, unknown>>;
    const media = source.prepare('SELECT * FROM user_media').all() as Array<Record<string, unknown>>;
    const folders = source.prepare('SELECT * FROM user_mp3_folders').all() as Array<Record<string, unknown>>;
    const tracks = source.prepare('SELECT * FROM user_mp3_tracks').all() as Array<Record<string, unknown>>;
    const voiceSettings = source.prepare('SELECT * FROM user_voice_settings').all() as Array<Record<string, unknown>>;

    const conn = await targetPool.getConnection();
    try {
      await conn.beginTransaction();

      for (const u of users) {
        await conn.execute(
          `INSERT INTO users (
            id, name, email, phone, access_code, status,
            can_upload_mp3, can_use_obd2, created_at, expires_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON DUPLICATE KEY UPDATE
            name = VALUES(name),
            phone = VALUES(phone),
            status = VALUES(status),
            can_upload_mp3 = VALUES(can_upload_mp3),
            can_use_obd2 = VALUES(can_use_obd2),
            expires_at = VALUES(expires_at)`,
          [
            Number(u.id),
            String(u.name ?? ''),
            String(u.email ?? '').trim().toLowerCase(),
            String(u.phone ?? ''),
            String(u.access_code ?? ''),
            u.status === 'pago' ? 'pago' : 'pendente',
            Number(u.can_upload_mp3 ?? 0) ? 1 : 0,
            Number(u.can_use_obd2 ?? 0) ? 1 : 0,
            toMySqlDatetime(String(u.created_at ?? new Date().toISOString())),
            toMySqlDatetime(String(u.expires_at ?? addTwelveMonthsIso())),
            toMySqlDatetime(String(u.updated_at ?? new Date().toISOString())),
          ]
        );
      }

      for (const a of admins) {
        await conn.execute(
          `INSERT INTO admins (id, username, display_name, password_hash, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?)
           ON DUPLICATE KEY UPDATE
             display_name = VALUES(display_name),
             password_hash = VALUES(password_hash)`,
          [
            Number(a.id),
            String(a.username ?? '').trim().toLowerCase(),
            String(a.display_name ?? 'Administrador K.I.T.T.'),
            String(a.password_hash ?? ''),
            toMySqlDatetime(String(a.created_at ?? new Date().toISOString())),
            toMySqlDatetime(String(a.updated_at ?? new Date().toISOString())),
          ]
        );
      }

      for (const f of folders) {
        await conn.execute(
          `INSERT IGNORE INTO user_mp3_folders (id, user_id, name, created_at)
           VALUES (?, ?, ?, ?)`,
          [
            String(f.id),
            Number(f.user_id),
            String(f.name ?? '').slice(0, 80),
            toMySqlDatetime(String(f.created_at ?? new Date().toISOString())),
          ]
        );
      }

      for (const t of tracks) {
        await conn.execute(
          `INSERT IGNORE INTO user_mp3_tracks (
            id, user_id, folder_id, title, original_filename, mime_type,
            file_path, file_size_bytes, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          [
            String(t.id),
            Number(t.user_id),
            t.folder_id ? String(t.folder_id) : null,
            String(t.title ?? ''),
            String(t.original_filename ?? ''),
            String(t.mime_type ?? 'audio/mpeg'),
            String(t.file_path ?? ''),
            Number(t.file_size_bytes ?? 0),
            toMySqlDatetime(String(t.created_at ?? new Date().toISOString())),
          ]
        );
      }

      for (const m of media) {
        await conn.execute(
          `INSERT IGNORE INTO user_media (
            id, user_id, media_type, mime_type, file_path,
            formatted_date_time, camera_label, duration_sec, file_size_bytes, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          [
            String(m.id),
            Number(m.user_id),
            m.media_type === 'video' ? 'video' : 'photo',
            String(m.mime_type ?? ''),
            String(m.file_path ?? ''),
            String(m.formatted_date_time ?? ''),
            String(m.camera_label ?? ''),
            m.duration_sec === null || m.duration_sec === undefined
              ? null
              : Number(m.duration_sec),
            Number(m.file_size_bytes ?? 0),
            toMySqlDatetime(String(m.created_at ?? new Date().toISOString())),
          ]
        );
      }

      for (const v of voiceSettings) {
        await conn.execute(
          `INSERT INTO user_voice_settings (
            user_id, selected_profile_id, custom_fish_reference_id,
            fish_audio_model, selected_system_voice_name, is_muted, echo_level, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          ON DUPLICATE KEY UPDATE
            selected_profile_id = VALUES(selected_profile_id),
            custom_fish_reference_id = VALUES(custom_fish_reference_id),
            fish_audio_model = VALUES(fish_audio_model),
            selected_system_voice_name = VALUES(selected_system_voice_name),
            is_muted = VALUES(is_muted),
            echo_level = VALUES(echo_level)`,
          [
            Number(v.user_id),
            String(v.selected_profile_id ?? 'fish_kitt_default'),
            String(v.custom_fish_reference_id ?? ''),
            String(v.fish_audio_model ?? 's3-pro'),
            v.selected_system_voice_name ? String(v.selected_system_voice_name) : null,
            Number(v.is_muted ?? 0) ? 1 : 0,
            Number(v.echo_level ?? 0.25),
            toMySqlDatetime(String(v.updated_at ?? new Date().toISOString())),
          ]
        );
      }

      await conn.commit();
      return {
        users: users.length,
        admins: admins.length,
        media: media.length,
        mp3Folders: folders.length,
        mp3Tracks: tracks.length,
        voiceSettings: voiceSettings.length,
      };
    } catch (err) {
      await conn.rollback();
      throw err;
    } finally {
      conn.release();
    }
  } finally {
    source.close();
  }
}

function extractMysqlErrorCode(err: unknown): string {
  if (typeof err !== 'object' || err === null) return '';
  if ('code' in err && typeof (err as { code?: unknown }).code === 'string') {
    return (err as { code: string }).code;
  }
  if ('errors' in err && Array.isArray((err as { errors?: unknown[] }).errors)) {
    for (const child of (err as { errors: unknown[] }).errors) {
      const childCode = extractMysqlErrorCode(child);
      if (childCode) return childCode;
    }
  }
  return '';
}

function isMysqlConnectivityError(err: unknown): boolean {
  const code = extractMysqlErrorCode(err);
  if (
    [
      'ECONNREFUSED',
      'ENOTFOUND',
      'ETIMEDOUT',
      'EHOSTUNREACH',
      'ENETUNREACH',
      'ECONNRESET',
      'EAI_AGAIN',
      'PROTOCOL_CONNECTION_LOST',
    ].includes(code)
  ) {
    return true;
  }
  const msg = err instanceof Error ? err.message : String(err ?? '');
  return /ECONNREFUSED|ENOTFOUND|ETIMEDOUT|EHOSTUNREACH|connect ECONNREFUSED/i.test(
    msg
  );
}

export async function initDatabase(): Promise<DbEngine> {
  if (initPromise) return initPromise;

  initPromise = (async () => {
    if (isMysqlEnvConfigured()) {
      const dbName = getSafeMysqlDbName(process.env.DB_NAME?.trim() || 'Kit');
      let pool = buildMysqlPoolFromEnv(true);
      try {
        try {
          await pool.query('SELECT 1');
        } catch (err: unknown) {
          const mysqlCode = extractMysqlErrorCode(err);
          if (mysqlCode === 'ER_BAD_DB_ERROR') {
            await pool.end().catch(() => undefined);
            const bootstrapPool = buildMysqlPoolFromEnv(false);
            try {
              await bootstrapPool.query(
                `CREATE DATABASE IF NOT EXISTS \`${dbName}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`
              );
            } finally {
              await bootstrapPool.end().catch(() => undefined);
            }
            pool = buildMysqlPoolFromEnv(true);
            await pool.query('SELECT 1');
          } else {
            throw err;
          }
        }

        await ensureMysqlSchema(pool);

        if (process.env.DB_MIGRATE_FROM_SQLITE === 'true') {
          const report = await migrateSqliteDataToMysql(pool);
          if (!report.skippedNoSqliteFile) {
            console.log('[DB] Migração automática SQLite -> MySQL concluída:', report);
          }
        }

        mysqlPool = pool;
        activeEngine = 'mysql';
        console.log(
          `[DB] Pool MySQL/MariaDB conectado em ${process.env.DB_HOST}:${process.env.DB_PORT || 3306}/${dbName}`
        );
        return 'mysql';
      } catch (err: unknown) {
        await pool.end().catch(() => undefined);
        if (
          isMysqlConnectivityError(err) &&
          process.env.DB_STRICT_MYSQL !== 'true'
        ) {
          const errCode = extractMysqlErrorCode(err) || 'UNREACHABLE';
          console.warn(
            `[DB] Servidor MySQL/MariaDB indisponível em ${process.env.DB_HOST}:${process.env.DB_PORT || 3306} (${errCode}); operando com fallback local SQLite em ./data/kit.db`
          );
        } else {
          throw err;
        }
      }
    }

    openSqliteDatabase();
    activeEngine = 'sqlite';
    if (!isMysqlEnvConfigured()) {
      console.log(
        '[DB] Variáveis DB_HOST/DB_NAME/DB_USER ausentes; operando com fallback local SQLite em ./data/kit.db'
      );
    }
    return 'sqlite';
  })();

  try {
    return await initPromise;
  } catch (err) {
    initPromise = null;
    throw err;
  }
}

export function getDbEngine(): DbEngine {
  return activeEngine;
}

export async function closeDatabase(): Promise<void> {
  if (mysqlPool) {
    await mysqlPool.end().catch(() => undefined);
    mysqlPool = null;
  }
  if (sqliteDb) {
    try {
      sqliteDb.close();
    } catch {
      // ignore close error
    }
    sqliteDb = null;
  }
  initPromise = null;
}

async function getMysqlPool(): Promise<Pool> {
  await initDatabase();
  if (!mysqlPool) {
    throw new Error('Pool MySQL não inicializado.');
  }
  return mysqlPool;
}

async function getSqlite(): Promise<DatabaseSync> {
  await initDatabase();
  return openSqliteDatabase();
}

// --- Password & Token Utilities ---

export function hashPassword(password: string): string {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${derived}`;
}

export function verifyPassword(password: string, storedHash: string): boolean {
  const parts = storedHash.split(':');
  if (parts.length !== 2) return false;
  const [salt, keyHex] = parts;
  if (!salt || !keyHex) return false;
  try {
    const keyBuf = Buffer.from(keyHex, 'hex');
    const derived = crypto.scryptSync(password, salt, 64);
    if (keyBuf.length !== derived.length) return false;
    return crypto.timingSafeEqual(keyBuf, derived);
  } catch {
    return false;
  }
}

export function addTwelveMonthsIso(fromDate = new Date()): string {
  const next = new Date(fromDate.getTime());
  next.setMonth(next.getMonth() + 12);
  return next.toISOString();
}

export async function generateUniqueAccessCode(): Promise<string> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    for (let i = 0; i < 40; i++) {
      const code = String(crypto.randomInt(100000, 1000000));
      const [rows] = await pool.execute<RowDataPacket[]>(
        'SELECT 1 FROM users WHERE access_code = ? LIMIT 1',
        [code]
      );
      if (rows.length === 0) return code;
    }
    throw new Error('Falha ao gerar código de acesso único de 6 dígitos.');
  }

  const db = await getSqlite();
  const checkStmt = db.prepare('SELECT 1 FROM users WHERE access_code = ?');
  for (let i = 0; i < 40; i++) {
    const code = String(crypto.randomInt(100000, 1000000));
    const exists = checkStmt.get(code);
    if (!exists) return code;
  }
  throw new Error('Falha ao gerar código de acesso único de 6 dígitos.');
}

// --- Users CRUD ---

export async function createUserRecord(input: {
  name: string;
  email: string;
  phone: string;
  status?: UserPaymentStatus;
  canUploadMp3?: boolean;
  canUseObd2?: boolean;
  accessCode?: string;
  expiresAt?: string;
}): Promise<DbUserRow> {
  const now = new Date();
  const createdAtIso = now.toISOString();
  const expiresAtIso = input.expiresAt ?? addTwelveMonthsIso(now);
  const accessCode = input.accessCode ?? (await generateUniqueAccessCode());
  const status: UserPaymentStatus = input.status === 'pago' ? 'pago' : 'pendente';
  const canUploadMp3 = input.canUploadMp3 ? 1 : 0;
  const canUseObd2 = input.canUseObd2 ? 1 : 0;

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const nowSql = toMySqlDatetime(now);
    const expiresSql = toMySqlDatetime(expiresAtIso);
    const [result] = await pool.execute<ResultSetHeader>(
      `INSERT INTO users (name, email, phone, access_code, status, can_upload_mp3, can_use_obd2, created_at, expires_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        input.name.trim(),
        input.email.trim().toLowerCase(),
        input.phone.trim(),
        accessCode,
        status,
        canUploadMp3,
        canUseObd2,
        nowSql,
        expiresSql,
        nowSql,
      ]
    );
    const row = await getUserById(Number(result.insertId));
    if (!row) throw new Error('Falha ao recuperar usuário cadastrado.');
    return row;
  }

  const db = await getSqlite();
  const insertStmt = db.prepare(`
    INSERT INTO users (name, email, phone, access_code, status, can_upload_mp3, can_use_obd2, created_at, expires_at, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);
  const res = insertStmt.run(
    input.name.trim(),
    input.email.trim().toLowerCase(),
    input.phone.trim(),
    accessCode,
    status,
    canUploadMp3,
    canUseObd2,
    createdAtIso,
    expiresAtIso,
    createdAtIso
  );

  const row = await getUserById(Number(res.lastInsertRowid));
  if (!row) throw new Error('Falha ao recuperar usuário cadastrado.');
  return row;
}

export async function getUserById(id: number): Promise<DbUserRow | null> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM users WHERE id = ? LIMIT 1',
      [id]
    );
    return rows[0] ? mapUserRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db.prepare('SELECT * FROM users WHERE id = ?').get(id) as
    | Record<string, unknown>
    | undefined;
  return row ? mapUserRow(row) : null;
}

export async function getUserByEmail(email: string): Promise<DbUserRow | null> {
  const cleanEmail = email.trim().toLowerCase();
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM users WHERE email = ? LIMIT 1',
      [cleanEmail]
    );
    return rows[0] ? mapUserRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM users WHERE email = ?')
    .get(cleanEmail) as Record<string, unknown> | undefined;
  return row ? mapUserRow(row) : null;
}

export async function getUserByPhone(phone: string): Promise<DbUserRow | null> {
  const normalizedInput = phone.replace(/\D/g, '');
  if (!normalizedInput) return null;

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.query<RowDataPacket[]>('SELECT * FROM users');
    const matched = rows.find(
      (u) => String(u.phone ?? '').replace(/\D/g, '') === normalizedInput
    );
    return matched ? mapUserRow(matched) : null;
  }

  const db = await getSqlite();
  const rows = db.prepare('SELECT * FROM users').all() as Array<Record<string, unknown>>;
  const matched = rows.find(
    (u) => String(u.phone ?? '').replace(/\D/g, '') === normalizedInput
  );
  return matched ? mapUserRow(matched) : null;
}

export async function getUserByAccessCode(code: string): Promise<DbUserRow | null> {
  const cleanCode = code.trim();
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM users WHERE access_code = ? LIMIT 1',
      [cleanCode]
    );
    return rows[0] ? mapUserRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM users WHERE access_code = ?')
    .get(cleanCode) as Record<string, unknown> | undefined;
  return row ? mapUserRow(row) : null;
}

export async function listAllUsersWithCounts(): Promise<AdminUserSummary[]> {
  const query = `
    SELECT
      u.*,
      COALESCE(m.media_count, 0) AS media_count,
      COALESCE(mp.mp3_count, 0) AS mp3_count
    FROM users u
    LEFT JOIN (
      SELECT user_id, COUNT(*) AS media_count
      FROM user_media
      GROUP BY user_id
    ) m ON m.user_id = u.id
    LEFT JOIN (
      SELECT user_id, COUNT(*) AS mp3_count
      FROM user_mp3_tracks
      GROUP BY user_id
    ) mp ON mp.user_id = u.id
    ORDER BY u.created_at DESC
  `;

  let rows: Array<Record<string, unknown>>;
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [mysqlRows] = await pool.query<RowDataPacket[]>(query);
    rows = mysqlRows;
  } else {
    const db = await getSqlite();
    rows = db.prepare(query).all() as Array<Record<string, unknown>>;
  }

  return rows.map((raw) => {
    const u = mapUserRow(raw);
    return {
      id: u.id,
      name: u.name,
      email: u.email,
      phone: u.phone,
      accessCode: u.access_code,
      status: u.status,
      canUploadMp3: Boolean(u.can_upload_mp3),
      canUseObd2: Boolean(u.can_use_obd2),
      createdAt: u.created_at,
      expiresAt: u.expires_at,
      updatedAt: u.updated_at,
      mediaCount: Number(raw.media_count ?? 0),
      mp3Count: Number(raw.mp3_count ?? 0),
    };
  });
}

export async function updateUserRecord(
  id: number,
  updates: {
    name?: string;
    email?: string;
    phone?: string;
    status?: UserPaymentStatus;
    canUploadMp3?: boolean;
    canUseObd2?: boolean;
    accessCode?: string;
    expiresAt?: string;
  }
): Promise<DbUserRow | null> {
  const existing = await getUserById(id);
  if (!existing) return null;

  const nextName = updates.name !== undefined ? updates.name.trim() : existing.name;
  const nextEmail =
    updates.email !== undefined
      ? updates.email.trim().toLowerCase()
      : existing.email;
  const nextPhone =
    updates.phone !== undefined ? updates.phone.trim() : existing.phone;
  const nextStatus: UserPaymentStatus =
    updates.status === 'pago' || updates.status === 'pendente'
      ? updates.status
      : existing.status;
  const nextCanUploadMp3 =
    updates.canUploadMp3 !== undefined
      ? updates.canUploadMp3
        ? 1
        : 0
      : existing.can_upload_mp3;
  const nextCanUseObd2 =
    updates.canUseObd2 !== undefined
      ? updates.canUseObd2
        ? 1
        : 0
      : existing.can_use_obd2;
  const nextCode =
    updates.accessCode !== undefined
      ? updates.accessCode.trim()
      : existing.access_code;
  const nextExpiresAt =
    updates.expiresAt !== undefined ? updates.expiresAt : existing.expires_at;
  const now = new Date();

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      `UPDATE users
       SET name = ?, email = ?, phone = ?, status = ?, can_upload_mp3 = ?, can_use_obd2 = ?, access_code = ?, expires_at = ?, updated_at = ?
       WHERE id = ?`,
      [
        nextName,
        nextEmail,
        nextPhone,
        nextStatus,
        nextCanUploadMp3,
        nextCanUseObd2,
        nextCode,
        toMySqlDatetime(nextExpiresAt),
        toMySqlDatetime(now),
        id,
      ]
    );
    return getUserById(id);
  }

  const db = await getSqlite();
  db.prepare(`
    UPDATE users
    SET name = ?, email = ?, phone = ?, status = ?, can_upload_mp3 = ?, can_use_obd2 = ?, access_code = ?, expires_at = ?, updated_at = ?
    WHERE id = ?
  `).run(
    nextName,
    nextEmail,
    nextPhone,
    nextStatus,
    nextCanUploadMp3,
    nextCanUseObd2,
    nextCode,
    nextExpiresAt,
    now.toISOString(),
    id
  );

  return getUserById(id);
}

export async function deleteUserRecord(id: number): Promise<boolean> {
  const mediaRows = await listUserMediaRows(id);
  const mp3Rows = await listUserMp3Tracks(id);

  let deletedCount = 0;
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [res] = await pool.execute<ResultSetHeader>(
      'DELETE FROM users WHERE id = ?',
      [id]
    );
    deletedCount = res.affectedRows;
  } else {
    const db = await getSqlite();
    const res = db.prepare('DELETE FROM users WHERE id = ?').run(id);
    deletedCount = Number(res.changes);
  }

  if (deletedCount > 0) {
    for (const m of mediaRows) {
      safeDeleteMediaFile(m.file_path);
    }
    for (const t of mp3Rows) {
      safeDeleteMp3File(t.file_path);
    }
    const userMediaDir = path.resolve(MEDIA_ROOT, String(id));
    if (
      userMediaDir.startsWith(MEDIA_ROOT + path.sep) &&
      fs.existsSync(userMediaDir)
    ) {
      try {
        fs.rmSync(userMediaDir, { recursive: true, force: true });
      } catch {
        // ignore cleanup failure
      }
    }
    const userMp3Dir = path.resolve(MP3_ROOT, String(id));
    if (
      userMp3Dir.startsWith(MP3_ROOT + path.sep) &&
      fs.existsSync(userMp3Dir)
    ) {
      try {
        fs.rmSync(userMp3Dir, { recursive: true, force: true });
      } catch {
        // ignore cleanup failure
      }
    }
    return true;
  }
  return false;
}

// --- Admin Management ---

export async function countAdmins(): Promise<number> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.query<RowDataPacket[]>(
      'SELECT COUNT(*) AS cnt FROM admins'
    );
    return Number(rows[0]?.cnt ?? 0);
  }

  const db = await getSqlite();
  const row = db.prepare('SELECT COUNT(*) AS cnt FROM admins').get() as {
    cnt: number;
  };
  return Number(row?.cnt ?? 0);
}

export async function createInitialAdmin(
  username: string,
  displayName: string,
  password: string
): Promise<{ id: number; username: string; displayName: string }> {
  const existingCount = await countAdmins();
  if (existingCount > 0) {
    throw new Error('O acesso de administrador já foi configurado.');
  }
  const now = new Date();
  const hash = hashPassword(password);
  const cleanUser = username.trim().toLowerCase();
  const cleanDisplay = displayName.trim();

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const nowSql = toMySqlDatetime(now);
    const [result] = await pool.execute<ResultSetHeader>(
      `INSERT INTO admins (username, display_name, password_hash, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?)`,
      [cleanUser, cleanDisplay, hash, nowSql, nowSql]
    );
    return {
      id: Number(result.insertId),
      username: cleanUser,
      displayName: cleanDisplay,
    };
  }

  const db = await getSqlite();
  const res = db
    .prepare(
      `INSERT INTO admins (username, display_name, password_hash, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?)`
    )
    .run(cleanUser, cleanDisplay, hash, now.toISOString(), now.toISOString());

  return {
    id: Number(res.lastInsertRowid),
    username: cleanUser,
    displayName: cleanDisplay,
  };
}

export async function verifyDbAdminCredentials(
  username: string,
  password: string
): Promise<{ id: number; username: string; displayName: string } | null> {
  const cleanUser = username.trim().toLowerCase();
  let row:
    | {
        id: number;
        username: string;
        display_name: string;
        password_hash: string;
      }
    | undefined;

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT id, username, display_name, password_hash FROM admins WHERE username = ? LIMIT 1',
      [cleanUser]
    );
    if (rows[0]) {
      row = {
        id: Number(rows[0].id),
        username: String(rows[0].username),
        display_name: String(rows[0].display_name),
        password_hash: String(rows[0].password_hash),
      };
    }
  } else {
    const db = await getSqlite();
    row = db
      .prepare('SELECT * FROM admins WHERE username = ?')
      .get(cleanUser) as
      | {
          id: number;
          username: string;
          display_name: string;
          password_hash: string;
        }
      | undefined;
  }

  if (!row) return null;
  if (!verifyPassword(password, row.password_hash)) return null;
  return {
    id: row.id,
    username: row.username,
    displayName: row.display_name,
  };
}

// --- Sessions ---

function hashToken(rawToken: string): string {
  return crypto.createHash('sha256').update(rawToken).digest('hex');
}

export async function createSession(
  role: 'user' | 'admin',
  subjectId: number,
  ttlHours = 24
): Promise<string> {
  const rawToken = crypto.randomBytes(32).toString('hex');
  const tokenHash = hashToken(rawToken);
  const now = new Date();
  const expires = new Date(now.getTime() + ttlHours * 3600 * 1000);

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const nowSql = toMySqlDatetime(now);
    const expSql = toMySqlDatetime(expires);
    await pool.execute('DELETE FROM sessions WHERE expires_at <= ?', [nowSql]);
    await pool.execute(
      `INSERT INTO sessions (token_hash, role, subject_id, expires_at, created_at)
       VALUES (?, ?, ?, ?, ?)`,
      [tokenHash, role, subjectId, expSql, nowSql]
    );
    return rawToken;
  }

  const db = await getSqlite();
  db.prepare('DELETE FROM sessions WHERE expires_at <= ?').run(now.toISOString());
  db.prepare(
    `INSERT INTO sessions (token_hash, role, subject_id, expires_at, created_at)
     VALUES (?, ?, ?, ?, ?)`
  ).run(tokenHash, role, subjectId, expires.toISOString(), now.toISOString());

  return rawToken;
}

export async function getValidSession(
  rawToken: string
): Promise<DbSessionRow | null> {
  if (!rawToken) return null;
  const tokenHash = hashToken(rawToken);

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT token_hash, role, subject_id, expires_at FROM sessions WHERE token_hash = ? LIMIT 1',
      [tokenHash]
    );
    if (!rows[0]) return null;
    const session = mapSessionRow(rows[0]);
    if (new Date(session.expires_at).getTime() <= Date.now()) {
      await pool.execute('DELETE FROM sessions WHERE token_hash = ?', [tokenHash]);
      return null;
    }
    return session;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM sessions WHERE token_hash = ?')
    .get(tokenHash) as Record<string, unknown> | undefined;
  if (!row) return null;
  const session = mapSessionRow(row);
  if (new Date(session.expires_at).getTime() <= Date.now()) {
    db.prepare('DELETE FROM sessions WHERE token_hash = ?').run(tokenHash);
    return null;
  }
  return session;
}

export async function deleteSession(rawToken: string): Promise<void> {
  if (!rawToken) return;
  const tokenHash = hashToken(rawToken);
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute('DELETE FROM sessions WHERE token_hash = ?', [tokenHash]);
    return;
  }
  const db = await getSqlite();
  db.prepare('DELETE FROM sessions WHERE token_hash = ?').run(tokenHash);
}

// --- Media File Confinement & SQL Operations ---

export function resolveSafeMediaPath(relativeFilePath: string): string {
  const resolved = path.resolve(MEDIA_ROOT, relativeFilePath);
  if (!resolved.startsWith(MEDIA_ROOT + path.sep)) {
    throw new Error('Caminho de mídia inválido.');
  }
  return resolved;
}

export function safeDeleteMediaFile(relativeFilePath: string): void {
  try {
    const resolved = resolveSafeMediaPath(relativeFilePath);
    if (fs.existsSync(resolved)) {
      fs.unlinkSync(resolved);
    }
  } catch {
    // ignore cleanup failures
  }
}

export async function saveUserMediaRecord(params: {
  id: string;
  userId: number;
  mediaType: MediaKind;
  mimeType: string;
  buffer: Buffer;
  formattedDateTime: string;
  cameraLabel: string;
  durationSec?: number | null;
}): Promise<DbMediaRow> {
  const ext =
    params.mediaType === 'photo'
      ? 'jpg'
      : params.mimeType.includes('mp4')
        ? 'mp4'
        : 'webm';
  const safeId = params.id.replace(/[^a-zA-Z0-9_-]/g, '');
  const relativePath = path.join(String(params.userId), `${safeId}.${ext}`);
  const fullPath = resolveSafeMediaPath(relativePath);

  fs.mkdirSync(path.dirname(fullPath), { recursive: true });
  fs.writeFileSync(fullPath, params.buffer);

  const now = new Date();
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      `INSERT INTO user_media (
        id, user_id, media_type, mime_type, file_path,
        formatted_date_time, camera_label, duration_sec, file_size_bytes, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        safeId,
        params.userId,
        params.mediaType,
        params.mimeType,
        relativePath,
        params.formattedDateTime,
        params.cameraLabel,
        params.durationSec ?? null,
        params.buffer.length,
        toMySqlDatetime(now),
      ]
    );
  } else {
    const db = await getSqlite();
    db.prepare(`
      INSERT INTO user_media (
        id, user_id, media_type, mime_type, file_path,
        formatted_date_time, camera_label, duration_sec, file_size_bytes, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      safeId,
      params.userId,
      params.mediaType,
      params.mimeType,
      relativePath,
      params.formattedDateTime,
      params.cameraLabel,
      params.durationSec ?? null,
      params.buffer.length,
      now.toISOString()
    );
  }

  const saved = await getMediaById(safeId);
  if (!saved) throw new Error('Falha ao salvar registro de mídia.');
  return saved;
}

export async function listUserMediaRows(userId: number): Promise<DbMediaRow[]> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_media WHERE user_id = ? ORDER BY created_at DESC',
      [userId]
    );
    return rows.map(mapMediaRow);
  }

  const db = await getSqlite();
  const rows = db
    .prepare(
      'SELECT * FROM user_media WHERE user_id = ? ORDER BY created_at DESC'
    )
    .all(userId) as Array<Record<string, unknown>>;
  return rows.map(mapMediaRow);
}

export async function getMediaById(mediaId: string): Promise<DbMediaRow | null> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_media WHERE id = ? LIMIT 1',
      [mediaId]
    );
    return rows[0] ? mapMediaRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM user_media WHERE id = ?')
    .get(mediaId) as Record<string, unknown> | undefined;
  return row ? mapMediaRow(row) : null;
}

export async function deleteUserMediaRecord(
  mediaId: string,
  userId: number
): Promise<boolean> {
  const existing = await getMediaById(mediaId);
  if (!existing || existing.user_id !== userId) return false;

  let changes = 0;
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [res] = await pool.execute<ResultSetHeader>(
      'DELETE FROM user_media WHERE id = ? AND user_id = ?',
      [mediaId, userId]
    );
    changes = res.affectedRows;
  } else {
    const db = await getSqlite();
    const res = db
      .prepare('DELETE FROM user_media WHERE id = ? AND user_id = ?')
      .run(mediaId, userId);
    changes = Number(res.changes);
  }

  if (changes > 0) {
    safeDeleteMediaFile(existing.file_path);
    return true;
  }
  return false;
}

export async function clearUserMediaRecords(userId: number): Promise<void> {
  const rows = await listUserMediaRows(userId);
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute('DELETE FROM user_media WHERE user_id = ?', [userId]);
  } else {
    const db = await getSqlite();
    db.prepare('DELETE FROM user_media WHERE user_id = ?').run(userId);
  }
  for (const r of rows) {
    safeDeleteMediaFile(r.file_path);
  }
}

// --- Voice Settings per User ---

export async function getUserVoiceSettings(
  userId: number
): Promise<DbVoiceSettingsRow | null> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_voice_settings WHERE user_id = ? LIMIT 1',
      [userId]
    );
    return rows[0] ? mapVoiceSettingsRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM user_voice_settings WHERE user_id = ?')
    .get(userId) as Record<string, unknown> | undefined;
  return row ? mapVoiceSettingsRow(row) : null;
}

export async function upsertUserVoiceSettings(
  userId: number,
  settings: {
    selectedProfileId: string;
    customFishReferenceId: string;
    fishAudioModel: string;
    selectedSystemVoiceName: string | null;
    isMuted: boolean;
    echoLevel: number;
  }
): Promise<void> {
  const now = new Date();
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      `INSERT INTO user_voice_settings (
        user_id, selected_profile_id, custom_fish_reference_id,
        fish_audio_model, selected_system_voice_name, is_muted, echo_level, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      ON DUPLICATE KEY UPDATE
        selected_profile_id = VALUES(selected_profile_id),
        custom_fish_reference_id = VALUES(custom_fish_reference_id),
        fish_audio_model = VALUES(fish_audio_model),
        selected_system_voice_name = VALUES(selected_system_voice_name),
        is_muted = VALUES(is_muted),
        echo_level = VALUES(echo_level),
        updated_at = VALUES(updated_at)`,
      [
        userId,
        settings.selectedProfileId,
        settings.customFishReferenceId,
        settings.fishAudioModel,
        settings.selectedSystemVoiceName,
        settings.isMuted ? 1 : 0,
        settings.echoLevel,
        toMySqlDatetime(now),
      ]
    );
    return;
  }

  const db = await getSqlite();
  db.prepare(`
    INSERT INTO user_voice_settings (
      user_id, selected_profile_id, custom_fish_reference_id,
      fish_audio_model, selected_system_voice_name, is_muted, echo_level, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(user_id) DO UPDATE SET
      selected_profile_id = excluded.selected_profile_id,
      custom_fish_reference_id = excluded.custom_fish_reference_id,
      fish_audio_model = excluded.fish_audio_model,
      selected_system_voice_name = excluded.selected_system_voice_name,
      is_muted = excluded.is_muted,
      echo_level = excluded.echo_level,
      updated_at = excluded.updated_at
  `).run(
    userId,
    settings.selectedProfileId,
    settings.customFishReferenceId,
    settings.fishAudioModel,
    settings.selectedSystemVoiceName,
    settings.isMuted ? 1 : 0,
    settings.echoLevel,
    now.toISOString()
  );
}

// --- User MP3 Folders & Tracks (Categorized Upload Library) ---

export function resolveSafeMp3Path(relativeFilePath: string): string {
  const resolved = path.resolve(MP3_ROOT, relativeFilePath);
  if (!resolved.startsWith(MP3_ROOT + path.sep)) {
    throw new Error('Caminho de arquivo MP3 inválido.');
  }
  return resolved;
}

export function safeDeleteMp3File(relativeFilePath: string): void {
  try {
    const resolved = resolveSafeMp3Path(relativeFilePath);
    if (fs.existsSync(resolved)) {
      fs.unlinkSync(resolved);
    }
  } catch {
    // ignore cleanup failures
  }
}

export async function listUserMp3Folders(
  userId: number
): Promise<DbMp3FolderRow[]> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_mp3_folders WHERE user_id = ? ORDER BY name ASC',
      [userId]
    );
    return rows.map(mapMp3FolderRow);
  }

  const db = await getSqlite();
  const rows = db
    .prepare(
      'SELECT * FROM user_mp3_folders WHERE user_id = ? ORDER BY name ASC'
    )
    .all(userId) as Array<Record<string, unknown>>;
  return rows.map(mapMp3FolderRow);
}

export async function getMp3FolderById(
  folderId: string
): Promise<DbMp3FolderRow | null> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_mp3_folders WHERE id = ? LIMIT 1',
      [folderId]
    );
    return rows[0] ? mapMp3FolderRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM user_mp3_folders WHERE id = ?')
    .get(folderId) as Record<string, unknown> | undefined;
  return row ? mapMp3FolderRow(row) : null;
}

export async function createUserMp3Folder(
  userId: number,
  name: string
): Promise<DbMp3FolderRow> {
  const cleanName = name.trim().slice(0, 60);
  const id = `fld_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
  const now = new Date();

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      `INSERT INTO user_mp3_folders (id, user_id, name, created_at)
       VALUES (?, ?, ?, ?)`,
      [id, userId, cleanName, toMySqlDatetime(now)]
    );
  } else {
    const db = await getSqlite();
    db.prepare(
      `INSERT INTO user_mp3_folders (id, user_id, name, created_at)
       VALUES (?, ?, ?, ?)`
    ).run(id, userId, cleanName, now.toISOString());
  }

  const row = await getMp3FolderById(id);
  if (!row) throw new Error('Falha ao criar pasta MP3.');
  return row;
}

export async function renameUserMp3Folder(
  folderId: string,
  userId: number,
  name: string
): Promise<DbMp3FolderRow | null> {
  const existing = await getMp3FolderById(folderId);
  if (!existing || existing.user_id !== userId) return null;
  const cleanName = name.trim().slice(0, 60);

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      'UPDATE user_mp3_folders SET name = ? WHERE id = ? AND user_id = ?',
      [cleanName, folderId, userId]
    );
  } else {
    const db = await getSqlite();
    db.prepare(
      'UPDATE user_mp3_folders SET name = ? WHERE id = ? AND user_id = ?'
    ).run(cleanName, folderId, userId);
  }

  return getMp3FolderById(folderId);
}

export async function deleteUserMp3Folder(
  folderId: string,
  userId: number
): Promise<boolean> {
  const existing = await getMp3FolderById(folderId);
  if (!existing || existing.user_id !== userId) return false;

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      'UPDATE user_mp3_tracks SET folder_id = NULL WHERE folder_id = ? AND user_id = ?',
      [folderId, userId]
    );
    const [res] = await pool.execute<ResultSetHeader>(
      'DELETE FROM user_mp3_folders WHERE id = ? AND user_id = ?',
      [folderId, userId]
    );
    return res.affectedRows > 0;
  }

  const db = await getSqlite();
  db.prepare(
    'UPDATE user_mp3_tracks SET folder_id = NULL WHERE folder_id = ? AND user_id = ?'
  ).run(folderId, userId);
  const res = db
    .prepare('DELETE FROM user_mp3_folders WHERE id = ? AND user_id = ?')
    .run(folderId, userId);
  return Number(res.changes) > 0;
}

export async function saveUserMp3Track(params: {
  id: string;
  userId: number;
  folderId: string | null;
  title: string;
  originalFilename: string;
  mimeType: string;
  buffer: Buffer;
}): Promise<DbMp3TrackRow> {
  const safeId = params.id.replace(/[^a-zA-Z0-9_-]/g, '');
  const relativePath = path.join(String(params.userId), `${safeId}.mp3`);
  const fullPath = resolveSafeMp3Path(relativePath);

  fs.mkdirSync(path.dirname(fullPath), { recursive: true });
  fs.writeFileSync(fullPath, params.buffer);

  const now = new Date();
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      `INSERT INTO user_mp3_tracks (
        id, user_id, folder_id, title, original_filename, mime_type,
        file_path, file_size_bytes, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        safeId,
        params.userId,
        params.folderId,
        params.title,
        params.originalFilename,
        params.mimeType,
        relativePath,
        params.buffer.length,
        toMySqlDatetime(now),
      ]
    );
  } else {
    const db = await getSqlite();
    db.prepare(`
      INSERT INTO user_mp3_tracks (
        id, user_id, folder_id, title, original_filename, mime_type,
        file_path, file_size_bytes, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      safeId,
      params.userId,
      params.folderId,
      params.title,
      params.originalFilename,
      params.mimeType,
      relativePath,
      params.buffer.length,
      now.toISOString()
    );
  }

  const saved = await getMp3TrackById(safeId);
  if (!saved) throw new Error('Falha ao salvar música MP3.');
  return saved;
}

export async function listUserMp3Tracks(
  userId: number
): Promise<DbMp3TrackRow[]> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_mp3_tracks WHERE user_id = ? ORDER BY created_at DESC',
      [userId]
    );
    return rows.map(mapMp3TrackRow);
  }

  const db = await getSqlite();
  const rows = db
    .prepare(
      'SELECT * FROM user_mp3_tracks WHERE user_id = ? ORDER BY created_at DESC'
    )
    .all(userId) as Array<Record<string, unknown>>;
  return rows.map(mapMp3TrackRow);
}

export async function getMp3TrackById(
  trackId: string
): Promise<DbMp3TrackRow | null> {
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [rows] = await pool.execute<RowDataPacket[]>(
      'SELECT * FROM user_mp3_tracks WHERE id = ? LIMIT 1',
      [trackId]
    );
    return rows[0] ? mapMp3TrackRow(rows[0]) : null;
  }

  const db = await getSqlite();
  const row = db
    .prepare('SELECT * FROM user_mp3_tracks WHERE id = ?')
    .get(trackId) as Record<string, unknown> | undefined;
  return row ? mapMp3TrackRow(row) : null;
}

export async function moveUserMp3Track(
  trackId: string,
  userId: number,
  folderId: string | null
): Promise<DbMp3TrackRow | null> {
  const existing = await getMp3TrackById(trackId);
  if (!existing || existing.user_id !== userId) return null;

  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    await pool.execute(
      'UPDATE user_mp3_tracks SET folder_id = ? WHERE id = ? AND user_id = ?',
      [folderId, trackId, userId]
    );
  } else {
    const db = await getSqlite();
    db.prepare(
      'UPDATE user_mp3_tracks SET folder_id = ? WHERE id = ? AND user_id = ?'
    ).run(folderId, trackId, userId);
  }

  return getMp3TrackById(trackId);
}

export async function deleteUserMp3Track(
  trackId: string,
  userId: number
): Promise<boolean> {
  const existing = await getMp3TrackById(trackId);
  if (!existing || existing.user_id !== userId) return false;

  let changes = 0;
  if (activeEngine === 'mysql') {
    const pool = await getMysqlPool();
    const [res] = await pool.execute<ResultSetHeader>(
      'DELETE FROM user_mp3_tracks WHERE id = ? AND user_id = ?',
      [trackId, userId]
    );
    changes = res.affectedRows;
  } else {
    const db = await getSqlite();
    const res = db
      .prepare('DELETE FROM user_mp3_tracks WHERE id = ? AND user_id = ?')
      .run(trackId, userId);
    changes = Number(res.changes);
  }

  if (changes > 0) {
    safeDeleteMp3File(existing.file_path);
    return true;
  }
  return false;
}
