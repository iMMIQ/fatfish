package store

const schemaSQL = `
CREATE TABLE IF NOT EXISTS channels (
    channel_id         TEXT PRIMARY KEY,
    epoch              INTEGER NOT NULL DEFAULT 1,
    active_segment_id  INTEGER NOT NULL DEFAULT 0,
    mute_until         INTEGER NOT NULL DEFAULT 0,
    last_committed_seq INTEGER NOT NULL DEFAULT 0,
    updated_at         INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS room_runtime_state (
    channel_id TEXT PRIMARY KEY,
    epoch      INTEGER NOT NULL DEFAULT 1,
    state_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_room_runtime_state_ts ON room_runtime_state(updated_at DESC);

CREATE TABLE IF NOT EXISTS members (
    channel_id   TEXT NOT NULL,
    member_id    TEXT NOT NULL,
    display_name TEXT NOT NULL,
    role         TEXT NOT NULL DEFAULT 'member',
    last_seen_at INTEGER NOT NULL,
    PRIMARY KEY (channel_id, member_id)
);

CREATE TABLE IF NOT EXISTS member_aliases (
    channel_id TEXT NOT NULL,
    member_id  TEXT NOT NULL,
    alias      TEXT NOT NULL,
    first_seen INTEGER NOT NULL,
    last_seen  INTEGER NOT NULL,
    PRIMARY KEY (channel_id, member_id, alias)
);

CREATE TABLE IF NOT EXISTS messages (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id      TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    platform_msg_id TEXT,
    sender_id       TEXT NOT NULL,
    sender_name     TEXT NOT NULL,
    from_bot        INTEGER NOT NULL DEFAULT 0,
    parts_json      TEXT NOT NULL,
    plain_text      TEXT NOT NULL,
    dedup_hash      TEXT NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL,
    UNIQUE (channel_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_messages_chan_ts ON messages(channel_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_messages_chan_sender ON messages(channel_id, sender_id, created_at DESC, from_bot);
CREATE INDEX IF NOT EXISTS idx_messages_platform_id ON messages(channel_id, platform_msg_id) WHERE platform_msg_id IS NOT NULL AND platform_msg_id != '';
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(created_at, id);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    tokens,
    ch_key,
    channel_id UNINDEXED,
    sender_id  UNINDEXED,
    created_at UNINDEXED,
    content='',
    contentless_delete=1,
    tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS media_assets (
    channel_id TEXT NOT NULL,
    media_id   TEXT NOT NULL,
    sha256     TEXT NOT NULL,
    mime_type  TEXT NOT NULL,
    byte_size  INTEGER NOT NULL,
    width      INTEGER NOT NULL,
    height     INTEGER NOT NULL,
    sender_id  TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (channel_id, media_id)
);
CREATE INDEX IF NOT EXISTS idx_media_expires ON media_assets(expires_at);
CREATE INDEX IF NOT EXISTS idx_media_sha256 ON media_assets(sha256);

CREATE TABLE IF NOT EXISTS segments (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id         TEXT NOT NULL,
    epoch              INTEGER NOT NULL,
    scope_hash         TEXT NOT NULL,
    pinned_snapshot    TEXT NOT NULL,
    summary_text       TEXT NOT NULL DEFAULT '',
    last_committed_seq INTEGER NOT NULL DEFAULT 0,
    created_at         INTEGER NOT NULL,
    last_active_at     INTEGER NOT NULL,
    closed_at          INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_segments_chan ON segments(channel_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_segments_open_idle ON segments(closed_at, last_active_at);

CREATE TABLE IF NOT EXISTS frames (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    segment_id    INTEGER NOT NULL REFERENCES segments(id),
    channel_id    TEXT NOT NULL,
    frame_index   INTEGER NOT NULL,
    role          TEXT NOT NULL,
    payload_json  TEXT NOT NULL,
    est_tokens    INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    UNIQUE (segment_id, frame_index)
);

CREATE TABLE IF NOT EXISTS deliveries (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id      TEXT NOT NULL,
    epoch           INTEGER NOT NULL,
    segment_id      INTEGER NOT NULL,
    status          TEXT NOT NULL,
    trigger_user_id TEXT NOT NULL DEFAULT '',
    plan_json       TEXT NOT NULL,
    sent_json       TEXT NOT NULL DEFAULT '[]',
    created_at      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deliveries_ts ON deliveries(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_deliveries_chan_ts ON deliveries(channel_id, created_at DESC);

CREATE TABLE IF NOT EXISTS kv_metrics (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id        TEXT NOT NULL,
    segment_id        INTEGER NOT NULL,
    model_id          TEXT NOT NULL,
    attempt           INTEGER NOT NULL,
    prompt_tokens     INTEGER NOT NULL,
    cached_tokens     INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL,
    prefix_hash       TEXT NOT NULL,
    miss_reason       TEXT NOT NULL DEFAULT '',
    latency_ms        INTEGER NOT NULL,
    created_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_kv_metrics_ts ON kv_metrics(created_at DESC);

CREATE TABLE IF NOT EXISTS infer_errors (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    role          TEXT NOT NULL,
    model_id      TEXT NOT NULL,
    status_code   INTEGER NOT NULL DEFAULT 0,
    err_kind      TEXT NOT NULL DEFAULT '',
    err_text      TEXT NOT NULL DEFAULT '',
    fallback_used INTEGER NOT NULL DEFAULT 0,
    latency_ms    INTEGER NOT NULL DEFAULT 0,
    created_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_infer_errors_ts ON infer_errors(created_at DESC);

CREATE TABLE IF NOT EXISTS episodes (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id        TEXT NOT NULL,
    start_seq         INTEGER NOT NULL,
    end_seq           INTEGER NOT NULL,
    start_ts          INTEGER NOT NULL,
    end_ts            INTEGER NOT NULL,
    topic             TEXT NOT NULL,
    summary           TEXT NOT NULL,
    participants_json TEXT NOT NULL,
    notable_json      TEXT NOT NULL,
    embed_f16         BLOB,
    created_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_episodes_chan_ts ON episodes(channel_id, end_ts DESC);
CREATE INDEX IF NOT EXISTS idx_episodes_chan_seq ON episodes(channel_id, end_seq DESC, start_seq);
CREATE INDEX IF NOT EXISTS idx_episodes_embed_len ON episodes(COALESCE(length(embed_f16), 0), channel_id, id DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS episodes_fts USING fts5(
    tokens, ch_key, channel_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS profiles (
    channel_id           TEXT NOT NULL,
    member_id            TEXT NOT NULL,
    summary              TEXT NOT NULL DEFAULT '',
    facts_json           TEXT NOT NULL,
    jokes_json           TEXT NOT NULL,
    events_json          TEXT NOT NULL DEFAULT '[]',
    style_note           TEXT NOT NULL DEFAULT '',
    style_history_json   TEXT NOT NULL DEFAULT '[]',
    relation_note        TEXT NOT NULL DEFAULT '',
    relation_history_json TEXT NOT NULL DEFAULT '[]',
    boundary_note        TEXT NOT NULL DEFAULT '',
    dismiss_count        INTEGER NOT NULL DEFAULT 0,
    last_dismissed_at    INTEGER NOT NULL DEFAULT 0,
    quiet_until          INTEGER NOT NULL DEFAULT 0,
    behavior_tag         TEXT NOT NULL DEFAULT '',
    pending_obs          INTEGER NOT NULL DEFAULT 0,
    last_consolidated_at INTEGER NOT NULL DEFAULT 0,
    updated_at           INTEGER NOT NULL,
    PRIMARY KEY (channel_id, member_id)
);

CREATE VIRTUAL TABLE IF NOT EXISTS profiles_fts USING fts5(
    tokens, ch_key, channel_id UNINDEXED, member_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS lore (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id TEXT NOT NULL,
    term       TEXT NOT NULL,
    meaning    TEXT NOT NULL,
    confidence REAL NOT NULL DEFAULT 0.5,
    updated_at INTEGER NOT NULL,
    UNIQUE (channel_id, term)
);

CREATE VIRTUAL TABLE IF NOT EXISTS lore_fts USING fts5(
    tokens, ch_key, channel_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS notes (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id TEXT NOT NULL,
    key        TEXT NOT NULL,
    content    TEXT NOT NULL,
    author_id  TEXT NOT NULL,
    pinned     INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (channel_id, key)
);

CREATE TABLE IF NOT EXISTS stickers (
    sticker_id   TEXT PRIMARY KEY,
    pack_id      TEXT NOT NULL,
    sha256       TEXT NOT NULL UNIQUE,
    rel_path     TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'ready',
    ocr_text     TEXT NOT NULL DEFAULT '',
    intent_text  TEXT NOT NULL DEFAULT '',
    content_text TEXT NOT NULL DEFAULT '',
    intent_f16   BLOB,
    content_f16  BLOB,
    created_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_stickers_status_created ON stickers(status, created_at);
CREATE INDEX IF NOT EXISTS idx_stickers_rel_path ON stickers(rel_path);

CREATE VIRTUAL TABLE IF NOT EXISTS stickers_fts USING fts5(
    tokens, pack_id UNINDEXED, content='', contentless_delete=1, tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS sticker_uses (
    channel_id TEXT NOT NULL,
    sticker_id TEXT NOT NULL,
    used_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sticker_uses_chan ON sticker_uses(channel_id, used_at DESC);
CREATE INDEX IF NOT EXISTS idx_sticker_uses_ts ON sticker_uses(used_at DESC);

CREATE TABLE IF NOT EXISTS schedules (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id       TEXT NOT NULL,
    creator_id       TEXT NOT NULL,
    kind             TEXT NOT NULL,
    cron_expr        TEXT NOT NULL DEFAULT '',
    market_days_only TEXT NOT NULL DEFAULT '',
    next_run_at      INTEGER NOT NULL,
    prompt           TEXT NOT NULL,
    enabled          INTEGER NOT NULL DEFAULT 1,
    created_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_schedules_due ON schedules(enabled, next_run_at);
CREATE INDEX IF NOT EXISTS idx_schedules_chan_enabled ON schedules(channel_id, enabled, next_run_at);

CREATE TABLE IF NOT EXISTS price_alerts (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id        TEXT NOT NULL,
    creator_id        TEXT NOT NULL,
    symbol            TEXT NOT NULL,
    display_name      TEXT NOT NULL DEFAULT '',
    market            TEXT NOT NULL DEFAULT '',
    condition         TEXT NOT NULL,
    threshold         REAL NOT NULL,
    cooldown_min      INTEGER NOT NULL DEFAULT 0,
    last_triggered_at INTEGER NOT NULL DEFAULT 0,
    prompt            TEXT NOT NULL DEFAULT '',
    enabled           INTEGER NOT NULL DEFAULT 1,
    created_at        INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_price_alerts_active ON price_alerts(enabled, channel_id);

CREATE TABLE IF NOT EXISTS daily_digests (
    channel_id TEXT NOT NULL,
    day_key    TEXT NOT NULL,
    report     TEXT NOT NULL,
    stats_json TEXT NOT NULL,
    embed_f16  BLOB,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (channel_id, day_key)
);
CREATE INDEX IF NOT EXISTS idx_daily_digests_embed_len ON daily_digests(COALESCE(length(embed_f16), 0), channel_id, created_at DESC);

CREATE TABLE IF NOT EXISTS mcp_tool_cache (
    server_name TEXT PRIMARY KEY,
    tools_json  TEXT NOT NULL,
    updated_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS calibrator_samples (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    model_key   TEXT NOT NULL,
    est_text    INTEGER NOT NULL,
    actual_tok  INTEGER NOT NULL,
    image_count INTEGER NOT NULL,
    created_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_calibrator_model ON calibrator_samples(model_key, id DESC);

CREATE TABLE IF NOT EXISTS kv_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS travel_state (
    id                      INTEGER PRIMARY KEY CHECK (id = 1),
    status                  TEXT NOT NULL DEFAULT 'staying',
    current_city_id         TEXT NOT NULL,
    next_city_id            TEXT NOT NULL DEFAULT '',
    planned_next_city_id    TEXT NOT NULL DEFAULT '',
    transit_layover_city_id TEXT NOT NULL DEFAULT '',
    transit_delay_min       INTEGER NOT NULL DEFAULT 0,
    transport_mode          TEXT NOT NULL DEFAULT '',
    arrived_at              INTEGER NOT NULL,
    depart_at               INTEGER NOT NULL,
    transit_eta             INTEGER NOT NULL DEFAULT 0,
    weather_summary         TEXT NOT NULL DEFAULT '',
    weather_code            INTEGER NOT NULL DEFAULT -1,
    weather_temp_c          REAL NOT NULL DEFAULT 0,
    weather_humidity        INTEGER NOT NULL DEFAULT 0,
    weather_temp_max_c      REAL NOT NULL DEFAULT 0,
    weather_temp_min_c      REAL NOT NULL DEFAULT 0,
    sunrise_local           TEXT NOT NULL DEFAULT '',
    sunset_local            TEXT NOT NULL DEFAULT '',
    prev_weather_code       INTEGER NOT NULL DEFAULT -1,
    prev_weather_temp_c     REAL NOT NULL DEFAULT 0,
    rain_streak             INTEGER NOT NULL DEFAULT 0,
    prev_tz_offset_sec      INTEGER NOT NULL DEFAULT 0,
    pending_arrival_post    INTEGER NOT NULL DEFAULT 0,
    next_journal_at         INTEGER NOT NULL DEFAULT 0,
    stay_json               TEXT NOT NULL DEFAULT '',
    luggage_json            TEXT NOT NULL DEFAULT '',
    trip_arc_json           TEXT NOT NULL DEFAULT '',
    last_journal_facet      TEXT NOT NULL DEFAULT '',
    carry_status_ttl        INTEGER NOT NULL DEFAULT 0,
    trips_since_home        INTEGER NOT NULL DEFAULT 0,
    weather_updated_at      INTEGER NOT NULL DEFAULT 0,
    last_journal_at         INTEGER NOT NULL DEFAULT 0,
    last_proactive_at       INTEGER NOT NULL DEFAULT 0,
    leg_count               INTEGER NOT NULL DEFAULT 1,
    total_distance_km       REAL NOT NULL DEFAULT 0,
    started_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS travel_photos (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    city_id    TEXT NOT NULL,
    city_name  TEXT NOT NULL,
    scene_key  TEXT NOT NULL,
    caption    TEXT NOT NULL DEFAULT '',
    prompt     TEXT NOT NULL DEFAULT '',
    sha256     TEXT NOT NULL,
    mime_type  TEXT NOT NULL,
    local_hour INTEGER NOT NULL DEFAULT 12,
    weather    TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_travel_photos_city ON travel_photos(city_id, created_at DESC);

CREATE TABLE IF NOT EXISTS travel_journal (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    city_id    TEXT NOT NULL,
    city_name  TEXT NOT NULL,
    country    TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'staying',
    weather    TEXT NOT NULL DEFAULT '',
    local_time TEXT NOT NULL DEFAULT '',
    kind       TEXT NOT NULL DEFAULT 'diary',
    content    TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_travel_journal_ts ON travel_journal(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_travel_journal_city ON travel_journal(city_id, created_at DESC);

CREATE TABLE IF NOT EXISTS travel_visits (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    city_id        TEXT NOT NULL,
    city_name      TEXT NOT NULL,
    country        TEXT NOT NULL,
    lat            REAL NOT NULL,
    lon            REAL NOT NULL,
    transport_mode TEXT NOT NULL DEFAULT '',
    distance_km    REAL NOT NULL DEFAULT 0,
    highlight      TEXT NOT NULL DEFAULT '',
    arrived_at     INTEGER NOT NULL,
    departed_at    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_travel_visits_ts ON travel_visits(arrived_at DESC);
CREATE INDEX IF NOT EXISTS idx_travel_visits_city_ts ON travel_visits(city_id, arrived_at DESC);

CREATE TABLE IF NOT EXISTS travel_suggestions (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  TEXT NOT NULL,
    member_id   TEXT NOT NULL,
    member_name TEXT NOT NULL,
    city_id     TEXT NOT NULL,
    city_name   TEXT NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'next_city',
    note        TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'pending',
    created_at  INTEGER NOT NULL,
    visited_at  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_travel_suggestions_status ON travel_suggestions(status, created_at ASC);
CREATE INDEX IF NOT EXISTS idx_travel_suggestions_chan_city ON travel_suggestions(channel_id, city_id, status);

CREATE TABLE IF NOT EXISTS trading_account (
    id                 INTEGER PRIMARY KEY CHECK (id = 1),
    initial_tokens     REAL NOT NULL DEFAULT 100000000,
    cash_tokens        REAL NOT NULL DEFAULT 100000000,
    tokens_per_cny     REAL NOT NULL DEFAULT 100,
    realized_pnl       REAL NOT NULL DEFAULT 0,
    total_fees         REAL NOT NULL DEFAULT 0,
    peak_nav_tokens    REAL NOT NULL DEFAULT 100000000,
    last_nav_tokens    REAL NOT NULL DEFAULT 100000000,
    max_drawdown_pct   REAL NOT NULL DEFAULT 0,
    win_trades         INTEGER NOT NULL DEFAULT 0,
    loss_trades        INTEGER NOT NULL DEFAULT 0,
    win_streak         INTEGER NOT NULL DEFAULT 0,
    paused             INTEGER NOT NULL DEFAULT 0,
    circuit_until      INTEGER NOT NULL DEFAULT 0,
    circuit_reason     TEXT NOT NULL DEFAULT '',
    mood_text          TEXT NOT NULL DEFAULT '',
    lessons_json       TEXT NOT NULL DEFAULT '[]',
    last_decision_slot TEXT NOT NULL DEFAULT '',
    last_decision_at   INTEGER NOT NULL DEFAULT 0,
    last_review_week   TEXT NOT NULL DEFAULT '',
    last_nav_day       TEXT NOT NULL DEFAULT '',
    last_proactive_at  INTEGER NOT NULL DEFAULT 0,
    started_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS trading_positions (
    symbol            TEXT PRIMARY KEY,
    name              TEXT NOT NULL,
    market            TEXT NOT NULL,
    currency          TEXT NOT NULL DEFAULT 'CNY',
    qty               REAL NOT NULL,
    sellable_qty      REAL NOT NULL,
    bought_today_qty  REAL NOT NULL DEFAULT 0,
    bought_day_key    TEXT NOT NULL DEFAULT '',
    avg_cost_local    REAL NOT NULL,
    avg_fx_to_cny     REAL NOT NULL DEFAULT 1,
    avg_cost_tokens   REAL NOT NULL,
    last_price        REAL NOT NULL DEFAULT 0,
    last_fx_to_cny    REAL NOT NULL DEFAULT 1,
    last_change_pct   REAL NOT NULL DEFAULT 0,
    high_water_price  REAL NOT NULL DEFAULT 0,
    stop_loss_price   REAL NOT NULL DEFAULT 0,
    take_profit_price REAL NOT NULL DEFAULT 0,
    trailing_stop_pct REAL NOT NULL DEFAULT 0,
    trailing_active   INTEGER NOT NULL DEFAULT 0,
    thesis            TEXT NOT NULL DEFAULT '',
    invalidation      TEXT NOT NULL DEFAULT '',
    pitch_id          INTEGER NOT NULL DEFAULT 0,
    opened_at         INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS trading_orders (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol            TEXT NOT NULL,
    name              TEXT NOT NULL,
    market            TEXT NOT NULL,
    currency          TEXT NOT NULL DEFAULT 'CNY',
    side              TEXT NOT NULL,
    order_type        TEXT NOT NULL DEFAULT 'market',
    qty               REAL NOT NULL,
    limit_price       REAL NOT NULL DEFAULT 0,
    fill_price        REAL NOT NULL DEFAULT 0,
    fx_to_cny         REAL NOT NULL DEFAULT 1,
    notional_tokens   REAL NOT NULL DEFAULT 0,
    fee_tokens        REAL NOT NULL DEFAULT 0,
    slippage_bps      REAL NOT NULL DEFAULT 0,
    realized_pnl      REAL NOT NULL DEFAULT 0,
    realized_pnl_pct  REAL NOT NULL DEFAULT 0,
    stop_loss_price   REAL NOT NULL DEFAULT 0,
    take_profit_price REAL NOT NULL DEFAULT 0,
    trailing_stop_pct REAL NOT NULL DEFAULT 0,
    status            TEXT NOT NULL DEFAULT 'pending',
    trigger_source    TEXT NOT NULL DEFAULT 'llm',
    thesis            TEXT NOT NULL DEFAULT '',
    invalidation      TEXT NOT NULL DEFAULT '',
    reason            TEXT NOT NULL DEFAULT '',
    pitch_id          INTEGER NOT NULL DEFAULT 0,
    expires_at        INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL,
    filled_at         INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_trading_orders_status ON trading_orders(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_trading_orders_filled ON trading_orders(filled_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS trading_nav_history (
    day_key        TEXT PRIMARY KEY,
    nav_tokens     REAL NOT NULL,
    cash_tokens    REAL NOT NULL,
    equity_tokens  REAL NOT NULL,
    return_pct     REAL NOT NULL DEFAULT 0,
    drawdown_pct   REAL NOT NULL DEFAULT 0,
    bench_cn       REAL NOT NULL DEFAULT 0,
    bench_us       REAL NOT NULL DEFAULT 0,
    bench_btc      REAL NOT NULL DEFAULT 0,
    holdings_count INTEGER NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS trading_journal (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    kind          TEXT NOT NULL DEFAULT 'decision',
    symbol        TEXT NOT NULL DEFAULT '',
    market_view   TEXT NOT NULL DEFAULT '',
    diary         TEXT NOT NULL,
    decision_json TEXT NOT NULL DEFAULT '',
    risk_notes    TEXT NOT NULL DEFAULT '',
    nav_tokens    REAL NOT NULL DEFAULT 0,
    created_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trading_journal_ts ON trading_journal(created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS trading_pitches (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id       TEXT NOT NULL,
    member_id        TEXT NOT NULL,
    member_name      TEXT NOT NULL,
    symbol           TEXT NOT NULL,
    name             TEXT NOT NULL,
    market           TEXT NOT NULL,
    note             TEXT NOT NULL DEFAULT '',
    pitch_price      REAL NOT NULL DEFAULT 0,
    status           TEXT NOT NULL DEFAULT 'pending',
    decision_note    TEXT NOT NULL DEFAULT '',
    outcome_notified INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    evaluated_at     INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_trading_pitches_status ON trading_pitches(status, created_at ASC);
CREATE INDEX IF NOT EXISTS idx_trading_pitches_chan ON trading_pitches(channel_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_trading_pitches_chan_ts ON trading_pitches(channel_id, created_at DESC);

CREATE TABLE IF NOT EXISTS trading_watchlist (
    symbol     TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    market     TEXT NOT NULL,
    note       TEXT NOT NULL DEFAULT '',
    source     TEXT NOT NULL DEFAULT 'llm',
    added_at   INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS member_flags (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id     TEXT NOT NULL,
    member_id      TEXT NOT NULL,
    member_name    TEXT NOT NULL,
    quote          TEXT NOT NULL,
    category       TEXT NOT NULL DEFAULT 'general',
    keyword        TEXT NOT NULL DEFAULT '',
    status         TEXT NOT NULL DEFAULT 'active',
    check_after_at INTEGER NOT NULL DEFAULT 0,
    expires_at     INTEGER NOT NULL DEFAULT 0,
    created_at     INTEGER NOT NULL,
    triggered_at   INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_member_flags_chan_member ON member_flags(channel_id, member_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_member_flags_chan_status_ts ON member_flags(channel_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_member_flags_due ON member_flags(status, check_after_at ASC);

CREATE TABLE IF NOT EXISTS steam_games (
    app_id            INTEGER PRIMARY KEY,
    itad_id           TEXT NOT NULL DEFAULT '',
    name_cn           TEXT NOT NULL DEFAULT '',
    name_en           TEXT NOT NULL DEFAULT '',
    app_type          TEXT NOT NULL DEFAULT 'game',
    header_url        TEXT NOT NULL DEFAULT '',
    short_desc        TEXT NOT NULL DEFAULT '',
    release_date      TEXT NOT NULL DEFAULT '',
    currency          TEXT NOT NULL DEFAULT 'CNY',
    is_free           INTEGER NOT NULL DEFAULT 0,
    initial_fen       INTEGER NOT NULL DEFAULT 0,
    final_fen         INTEGER NOT NULL DEFAULT 0,
    discount_pct      INTEGER NOT NULL DEFAULT 0,
    review_score_desc TEXT NOT NULL DEFAULT '',
    review_pct        INTEGER NOT NULL DEFAULT 0,
    review_total      INTEGER NOT NULL DEFAULT 0,
    hist_low_fen      INTEGER NOT NULL DEFAULT 0,
    hist_low_cut      INTEGER NOT NULL DEFAULT 0,
    hist_low_at       INTEGER NOT NULL DEFAULT 0,
    hist_low_source   TEXT NOT NULL DEFAULT '',
    hist_updated_at   INTEGER NOT NULL DEFAULT 0,
    observed_low_fen  INTEGER NOT NULL DEFAULT 0,
    observed_low_at   INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_steam_games_updated ON steam_games(updated_at DESC);

CREATE TABLE IF NOT EXISTS steam_watches (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id              TEXT NOT NULL,
    creator_id              TEXT NOT NULL,
    creator_name            TEXT NOT NULL DEFAULT '',
    app_id                  INTEGER NOT NULL,
    game_name               TEXT NOT NULL DEFAULT '',
    mode                    TEXT NOT NULL DEFAULT 'match_low',
    target_price_fen        INTEGER NOT NULL DEFAULT 0,
    min_discount_pct        INTEGER NOT NULL DEFAULT 0,
    note                    TEXT NOT NULL DEFAULT '',
    enabled                 INTEGER NOT NULL DEFAULT 1,
    last_in_sale            INTEGER NOT NULL DEFAULT 0,
    last_notified_price_fen INTEGER NOT NULL DEFAULT 0,
    last_notified_at        INTEGER NOT NULL DEFAULT 0,
    created_at              INTEGER NOT NULL,
    updated_at              INTEGER NOT NULL,
    UNIQUE (channel_id, app_id)
);
CREATE INDEX IF NOT EXISTS idx_steam_watches_active ON steam_watches(enabled, channel_id, app_id);

CREATE TABLE IF NOT EXISTS steam_deal_dispatches (
    channel_id  TEXT NOT NULL,
    app_id      INTEGER NOT NULL,
    price_fen   INTEGER NOT NULL DEFAULT 0,
    notified_at INTEGER NOT NULL,
    PRIMARY KEY (channel_id, app_id)
);
CREATE INDEX IF NOT EXISTS idx_steam_deal_dispatches_ts ON steam_deal_dispatches(notified_at DESC);

CREATE TABLE IF NOT EXISTS trip_drafts (
    channel_id   TEXT NOT NULL,
    slug         TEXT NOT NULL,
    title        TEXT NOT NULL,
    destination  TEXT NOT NULL DEFAULT '',
    start_date   TEXT NOT NULL DEFAULT '',
    end_date     TEXT NOT NULL DEFAULT '',
    status       TEXT NOT NULL DEFAULT 'active',
    version      INTEGER NOT NULL DEFAULT 1,
    payload_json TEXT NOT NULL,
    updated_by   TEXT NOT NULL DEFAULT '',
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (channel_id, slug)
);
CREATE INDEX IF NOT EXISTS idx_trip_drafts_chan_updated ON trip_drafts(channel_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS member_travel_prefs (
    channel_id TEXT NOT NULL,
    member_id  TEXT NOT NULL,
    home_city  TEXT NOT NULL DEFAULT '',
    loyalty    TEXT NOT NULL DEFAULT '',
    companions TEXT NOT NULL DEFAULT '',
    pace       TEXT NOT NULL DEFAULT '',
    dietary    TEXT NOT NULL DEFAULT '',
    interests  TEXT NOT NULL DEFAULT '',
    visas      TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (channel_id, member_id)
);

CREATE TABLE IF NOT EXISTS poi_geo_cache (
    cache_key  TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    region     TEXT NOT NULL DEFAULT '',
    timezone   TEXT NOT NULL DEFAULT '',
    lat        REAL NOT NULL,
    lon        REAL NOT NULL,
    source     TEXT NOT NULL DEFAULT '',
    extra_json TEXT NOT NULL DEFAULT '',
    not_found  INTEGER NOT NULL DEFAULT 0,
    expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_poi_geo_cache_exp ON poi_geo_cache(expires_at);

CREATE TABLE IF NOT EXISTS travel_poi_notes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  TEXT NOT NULL,
    city        TEXT NOT NULL,
    poi_name    TEXT NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'tip',
    note        TEXT NOT NULL,
    author_id   TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'pending',
    verified_at TEXT NOT NULL DEFAULT '',
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_travel_poi_notes_chan_city ON travel_poi_notes(channel_id, status, city, updated_at DESC);

CREATE TABLE IF NOT EXISTS api_usage_daily (
    day_key           TEXT NOT NULL,
    provider          TEXT NOT NULL,
    role              TEXT NOT NULL,
    model_id          TEXT NOT NULL,
    sku               TEXT NOT NULL,
    calls             INTEGER NOT NULL DEFAULT 0,
    errors            INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    cached_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    latency_ms        INTEGER NOT NULL DEFAULT 0,
    updated_at        INTEGER NOT NULL,
    PRIMARY KEY (day_key, provider, role, model_id, sku)
);
CREATE INDEX IF NOT EXISTS idx_api_usage_daily_day ON api_usage_daily(day_key DESC);

CREATE TABLE IF NOT EXISTS billing_snapshots (
    provider     TEXT NOT NULL,
    period_key   TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    error_text   TEXT NOT NULL DEFAULT '',
    fetched_at   INTEGER NOT NULL,
    PRIMARY KEY (provider, period_key)
);
`
