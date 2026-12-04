CREATE TABLE IF NOT EXISTS consultations (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_code      VARCHAR(32)  NOT NULL,
    specialty         VARCHAR(100) NOT NULL,
    consultation_date DATE         NOT NULL,
    conclusion        TEXT         NOT NULL,
    recommendations   TEXT         NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT conclusion_min_len CHECK (char_length(conclusion) >= 20),
    CONSTRAINT patient_code_not_blank CHECK (length(btrim(patient_code)) > 0),
    CONSTRAINT specialty_not_blank CHECK (length(btrim(specialty)) > 0)
);

CREATE INDEX IF NOT EXISTS idx_consultations_specialty_id
    ON consultations (specialty, id);

CREATE TABLE IF NOT EXISTS tasks (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    record_id    BIGINT       NOT NULL REFERENCES consultations (id) ON DELETE CASCADE,
    status       VARCHAR(16)  NOT NULL DEFAULT 'queued',
    seed         BIGINT       NOT NULL,
    attempts     INT          NOT NULL DEFAULT 0,
    max_attempts INT          NOT NULL DEFAULT 3,
    token        BIGINT       NOT NULL DEFAULT 0,
    lease_until  TIMESTAMPTZ,
    worker_id    TEXT,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    CONSTRAINT tasks_status_check CHECK (status IN ('queued', 'running', 'done', 'failed'))
);

CREATE INDEX IF NOT EXISTS idx_tasks_status_created ON tasks (status, created_at);

CREATE TABLE IF NOT EXISTS task_results (
    task_id    BIGINT      PRIMARY KEY REFERENCES tasks (id) ON DELETE CASCADE,
    token      BIGINT      NOT NULL,
    worker_id  TEXT        NOT NULL,
    result     JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS task_events (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id    BIGINT      NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    event      VARCHAR(16) NOT NULL,
    worker_id  TEXT,
    token      BIGINT,
    at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events (task_id);
