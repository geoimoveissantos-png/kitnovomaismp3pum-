import 'dotenv/config';
import {
  buildMysqlPoolFromEnv,
  ensureMysqlSchema,
  migrateSqliteDataToMysql,
} from './kitDatabase';

async function runMigration() {
  const host = process.env.DB_HOST?.trim();
  const dbName = process.env.DB_NAME?.trim();
  const dbUser = process.env.DB_USER?.trim();

  if (!host || !dbName || !dbUser) {
    console.error(
      'Configure DB_HOST, DB_PORT, DB_NAME, DB_USER e DB_PASSWORD antes de executar a migração para MySQL/MariaDB.'
    );
    process.exit(1);
  }

  if (!/^[a-zA-Z0-9_]{1,64}$/.test(dbName)) {
    console.error('DB_NAME inválido.');
    process.exit(1);
  }

  const bootstrapPool = buildMysqlPoolFromEnv(false);
  try {
    await bootstrapPool.query(
      `CREATE DATABASE IF NOT EXISTS \`${dbName}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`
    );
  } finally {
    await bootstrapPool.end().catch(() => undefined);
  }

  const pool = buildMysqlPoolFromEnv(true);
  try {
    await ensureMysqlSchema(pool);
    const report = await migrateSqliteDataToMysql(pool);
    if (report.skippedNoSqliteFile) {
      console.log(
        `Banco MySQL "${dbName}" criado e tabelas validadas. Nenhum arquivo ./data/kit.db local encontrado para migrar.`
      );
    } else {
      console.log('Migração SQLite -> MySQL concluída com sucesso:', report);
    }
  } finally {
    await pool.end().catch(() => undefined);
  }
}

runMigration().catch((err) => {
  console.error('Erro na migração para MySQL:', err instanceof Error ? err.message : err);
  process.exit(1);
});
