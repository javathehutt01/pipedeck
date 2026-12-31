-- O mesmo texto roda no SQLite e no Postgres. {serial} e {bytes} são trocados por src/db.rs.
-- Hora é inteiro em milissegundos. JSON é texto.

CREATE TABLE settings (
  name TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE users (
  id TEXT PRIMARY KEY,
  login TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  role TEXT NOT NULL,
  state TEXT NOT NULL,
  note TEXT NOT NULL,
  password TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  last_seen_at BIGINT
);

CREATE TABLE sessions (
  hash TEXT PRIMARY KEY,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  created_at BIGINT NOT NULL,
  expires_at BIGINT NOT NULL
);
CREATE INDEX sessions_user ON sessions(user_id);
CREATE INDEX sessions_expiry ON sessions(expires_at);

CREATE TABLE tokens (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  role TEXT NOT NULL,
  prefix TEXT NOT NULL,
  hash TEXT NOT NULL UNIQUE,
  created_by TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  expires_at BIGINT,
  last_used_at BIGINT
);

CREATE TABLE connectors (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  name_key TEXT NOT NULL UNIQUE,
  description TEXT NOT NULL,
  kind TEXT NOT NULL,
  role TEXT NOT NULL,
  config TEXT NOT NULL,
  secret_names TEXT NOT NULL,
  -- Sobe quando um campo ou um segredo muda. Um pipeline em execução reinicia por causa dele.
  config_revision BIGINT NOT NULL,
  status TEXT NOT NULL,
  created_by TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  updated_at BIGINT NOT NULL,
  -- Sobe também quando só a situação muda, para o canal ao vivo.
  touched_at BIGINT NOT NULL
);
CREATE INDEX connectors_touched ON connectors(touched_at);

CREATE TABLE secrets (
  connector_id TEXT PRIMARY KEY REFERENCES connectors(id) ON DELETE CASCADE,
  sealed {bytes} NOT NULL
);

CREATE TABLE pipelines (
  id TEXT PRIMARY KEY,
  slug TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  name_key TEXT NOT NULL UNIQUE,
  spec TEXT NOT NULL,
  mode TEXT NOT NULL,
  verify_hours BIGINT NOT NULL,
  want TEXT NOT NULL,
  revision BIGINT NOT NULL,
  source_id TEXT NOT NULL REFERENCES connectors(id),
  destination_id TEXT NOT NULL REFERENCES connectors(id),
  deleting BIGINT NOT NULL,
  next_run BIGINT,
  created_by TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  updated_at BIGINT NOT NULL
);
CREATE INDEX pipelines_source ON pipelines(source_id);
CREATE INDEX pipelines_destination ON pipelines(destination_id);
CREATE INDEX pipelines_next_run ON pipelines(next_run) WHERE next_run IS NOT NULL;
CREATE INDEX pipelines_updated ON pipelines(updated_at);

CREATE TABLE statuses (
  pipeline_id TEXT PRIMARY KEY REFERENCES pipelines(id) ON DELETE CASCADE,
  phase TEXT NOT NULL,
  status TEXT NOT NULL,
  -- A revisão que o worker executa agora.
  applied_revision BIGINT NOT NULL,
  changed_at BIGINT NOT NULL
);
CREATE INDEX statuses_changed ON statuses(changed_at);

-- Os últimos registros, antes e depois. Só quem pode ver registros lê esta tabela.
CREATE TABLE recent_records (
  pipeline_id TEXT PRIMARY KEY REFERENCES pipelines(id) ON DELETE CASCADE,
  records TEXT NOT NULL,
  at BIGINT NOT NULL
);

CREATE TABLE commits (
  pipeline_id TEXT PRIMARY KEY REFERENCES pipelines(id) ON DELETE CASCADE,
  epoch BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  position TEXT NOT NULL,
  totals TEXT NOT NULL,
  load_number BIGINT NOT NULL,
  at BIGINT NOT NULL
);

CREATE TABLE memories (
  pipeline_id TEXT PRIMARY KEY REFERENCES pipelines(id) ON DELETE CASCADE,
  seq BIGINT NOT NULL,
  memory {bytes} NOT NULL
);

CREATE TABLE dead_letters (
  id TEXT PRIMARY KEY,
  pipeline_id TEXT NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
  seq BIGINT NOT NULL,
  -- Zero até a entrega `seq` se confirmar.
  visible BIGINT NOT NULL,
  stream TEXT NOT NULL,
  op TEXT NOT NULL,
  record TEXT NOT NULL,
  key_hash BIGINT,
  reason TEXT NOT NULL,
  rejected_by TEXT NOT NULL,
  step_id TEXT,
  origin TEXT NOT NULL,
  state TEXT NOT NULL,
  at BIGINT NOT NULL,
  decided_at BIGINT,
  decided_by TEXT
);
CREATE INDEX dead_letters_list ON dead_letters(pipeline_id, visible, id);
CREATE INDEX dead_letters_state ON dead_letters(pipeline_id, visible, state, id);
CREATE INDEX dead_letters_open ON dead_letters(pipeline_id, stream, key_hash)
  WHERE visible = 1 AND state IN ('waiting', 'resending');
CREATE INDEX dead_letters_staged ON dead_letters(pipeline_id, seq) WHERE visible = 0;
CREATE INDEX dead_letters_decided ON dead_letters(decided_at) WHERE decided_at IS NOT NULL;

CREATE TABLE loads (
  pipeline_id TEXT NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
  number BIGINT NOT NULL,
  cause TEXT NOT NULL,
  state TEXT NOT NULL,
  created_at BIGINT NOT NULL,
  started_at BIGINT,
  ended_at BIGINT,
  read BIGINT NOT NULL,
  delivered BIGINT NOT NULL,
  rejected BIGINT NOT NULL,
  removed BIGINT,
  message TEXT NOT NULL,
  -- As contas do pipeline quando a carga começou.
  base TEXT,
  confirm_sweep BIGINT NOT NULL,
  PRIMARY KEY (pipeline_id, number)
);
-- Duas cargas do mesmo pipeline nunca ficam abertas ao mesmo tempo.
CREATE UNIQUE INDEX loads_open ON loads(pipeline_id) WHERE ended_at IS NULL;

CREATE TABLE samples (
  pipeline_id TEXT NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
  -- A largura da janela, em milissegundos: 5 s, 1 min ou 1 h. Os valores são totais da janela, e não taxas.
  width BIGINT NOT NULL,
  at BIGINT NOT NULL,
  read DOUBLE PRECISION NOT NULL,
  delivered DOUBLE PRECISION NOT NULL,
  rejected DOUBLE PRECISION NOT NULL,
  read_bytes DOUBLE PRECISION NOT NULL,
  written_bytes DOUBLE PRECISION NOT NULL,
  lag_seconds DOUBLE PRECISION,
  PRIMARY KEY (pipeline_id, width, at)
);
CREATE INDEX samples_time ON samples(width, at);

CREATE TABLE events (
  id {serial},
  at BIGINT NOT NULL,
  level TEXT NOT NULL,
  message TEXT NOT NULL,
  pipeline_id TEXT,
  pipeline_name TEXT,
  connector_id TEXT,
  connector_name TEXT,
  actor TEXT
);
CREATE INDEX events_pipeline ON events(pipeline_id, id);
CREATE INDEX events_connector ON events(connector_id, id);
CREATE INDEX events_level ON events(level, id);
CREATE INDEX events_time ON events(at);

CREATE TABLE logs (
  id {serial},
  pipeline_id TEXT NOT NULL,
  at BIGINT NOT NULL,
  level TEXT NOT NULL,
  message TEXT NOT NULL
);
CREATE INDEX logs_pipeline ON logs(pipeline_id, id);
CREATE INDEX logs_time ON logs(at);

CREATE TABLE audit (
  id {serial},
  at BIGINT NOT NULL,
  actor TEXT NOT NULL,
  token TEXT,
  action TEXT NOT NULL,
  message TEXT NOT NULL,
  target_id TEXT,
  target_name TEXT,
  changes TEXT NOT NULL,
  address TEXT NOT NULL
);
CREATE INDEX audit_actor ON audit(actor, id);
CREATE INDEX audit_action ON audit(action, id);

CREATE TABLE verifications (
  id TEXT PRIMARY KEY,
  pipeline_id TEXT NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
  state TEXT NOT NULL,
  started_at BIGINT NOT NULL,
  ended_at BIGINT,
  started_by TEXT NOT NULL,
  streams TEXT NOT NULL,
  missing BIGINT NOT NULL,
  extra BIGINT NOT NULL,
  message TEXT NOT NULL
);
CREATE INDEX verifications_pipeline ON verifications(pipeline_id, started_at);
CREATE UNIQUE INDEX verifications_open ON verifications(pipeline_id) WHERE ended_at IS NULL;

CREATE TABLE workers (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  version TEXT NOT NULL,
  draining BIGINT NOT NULL,
  started_at BIGINT NOT NULL,
  heartbeat_at BIGINT NOT NULL,
  cpu_percent DOUBLE PRECISION NOT NULL,
  memory_bytes BIGINT NOT NULL,
  cores BIGINT NOT NULL,
  capacity BIGINT NOT NULL
);

-- Quem manda em quê. O nome é `pipeline:<id>`, `verification:<id>` ou `leader`. A linha fica depois de solta: o epoch
-- nunca volta.
CREATE TABLE leases (
  name TEXT PRIMARY KEY,
  holder TEXT,
  epoch BIGINT NOT NULL,
  expires_at BIGINT NOT NULL
);
CREATE INDEX leases_holder ON leases(holder) WHERE holder IS NOT NULL;

-- O que um pipeline deixou em uma origem que ele não usa mais, como um slot do Postgres.
CREATE TABLE cleanups (
  id {serial},
  pipeline_id TEXT NOT NULL,
  slug TEXT NOT NULL,
  connector_id TEXT NOT NULL REFERENCES connectors(id),
  -- A revisão que deixou de usar esta origem. A limpeza espera o worker chegar nela.
  revision BIGINT NOT NULL,
  attempts BIGINT NOT NULL,
  next_at BIGINT NOT NULL,
  message TEXT NOT NULL
);
CREATE INDEX cleanups_connector ON cleanups(connector_id);
CREATE INDEX cleanups_pipeline ON cleanups(pipeline_id);
