CREATE TABLE IF NOT EXISTS daily_wiki_summary (
    event_date   DATE   NOT NULL,
    wiki         TEXT   NOT NULL,
    edits        BIGINT NOT NULL,
    bot_edits    BIGINT NOT NULL,
    unique_users BIGINT NOT NULL,
    net_bytes    BIGINT NOT NULL,
    PRIMARY KEY (event_date, wiki)
);

CREATE TABLE IF NOT EXISTS edits_per_minute (
    minute_start TIMESTAMPTZ NOT NULL,
    wiki         TEXT        NOT NULL,
    is_bot       BOOLEAN     NOT NULL,
    edits        BIGINT      NOT NULL,
    PRIMARY KEY (minute_start, wiki, is_bot)
);
