---
title: Team Overview & Executive Performance
description: Comprehensive match analytics, weekly momentum, map dominance, and core squad ratings for OUR_TEAM.
---

# 🎮 Valorant Squad Analytics — Team Overview

Welcome to the executive command center for **OUR_TEAM** (Captain: **Agamemnon**). Real-time analytics ingested across all competitive matches from Databricks Unity Catalog.

> 🤖 **New AI Feature:** Query your squad data in plain English! Try the [**AI Tactical Coach & Natural Language BI Terminal →**](/ai-assistant)

{% range_calendar
    id="date_filter"
    title="Match Date Range"
    default_range="all time"
/%}

```sql kpi_summary
SELECT 
    COUNT(match_id) AS total_matches,
    AVG(CASE WHEN is_our_team_win THEN 1.0 ELSE 0.0 END) AS win_rate_ratio,
    SUM(our_team_rounds_won) AS rounds_won,
    SUM(opponent_rounds_won) AS rounds_lost,
    SUM(round_differential) AS net_differential
FROM valorant.gold.gold_match_summary
WHERE match_date {{date_filter.between}}
```

```sql weekly_trend
SELECT
    CAST(DATE_TRUNC('WEEK', match_date) AS STRING) AS week_label,
    SUM(CASE WHEN is_our_team_win = true THEN 1 ELSE 0 END) AS matches_won,
    SUM(CASE WHEN match_outcome = 'DEFEAT' THEN 1 ELSE 0 END) AS matches_lost,
    ROUND(SUM(CASE WHEN is_our_team_win = true THEN 1 ELSE 0 END) * 1.0 / COUNT(*), 3) AS win_rate_ratio,
    COUNT(*) AS matches_played
FROM valorant.gold.gold_match_summary
WHERE match_date {{date_filter.between}}
GROUP BY DATE_TRUNC('WEEK', match_date)
ORDER BY DATE_TRUNC('WEEK', match_date) ASC
```

```sql map_dominance
SELECT 
    map_name,
    COUNT(match_id) AS matches_played,
    SUM(CASE WHEN is_our_team_win THEN 1 ELSE 0 END) AS matches_won,
    SUM(CASE WHEN is_our_team_win = false AND match_outcome = 'DEFEAT' THEN 1 ELSE 0 END) AS matches_lost,
    AVG(CASE WHEN is_our_team_win THEN 1.0 ELSE 0.0 END) AS win_rate_ratio,
    SUM(round_differential) AS round_differential
FROM valorant.gold.gold_match_summary
WHERE match_date {{date_filter.between}}
GROUP BY map_name
ORDER BY matches_played DESC
```

```sql core_squad_leaderboard
WITH filtered AS (
    SELECT *
    FROM valorant.gold.gold_player_match_performance
    WHERE is_core_team = true
      AND match_date {{date_filter.between}}
),
player_totals AS (
    SELECT
        current_display_name AS player_name,
        COUNT(*) AS matches_played,
        ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS kd_ratio,
        ROUND(AVG(average_damage_per_round), 1) AS adr,
        ROUND(AVG(average_combat_score), 1) AS acs,
        ROUND(AVG(headshot_pct) / 100.0, 3) AS headshot_ratio
    FROM filtered
    GROUP BY current_display_name
),
most_played AS (
    SELECT
        current_display_name AS player_name,
        agent_name AS primary_agent,
        agent_role AS primary_role,
        ROW_NUMBER() OVER (PARTITION BY current_display_name ORDER BY COUNT(*) DESC, agent_name ASC) AS rn
    FROM filtered
    GROUP BY current_display_name, agent_name, agent_role
)
SELECT
    t.player_name,
    m.primary_agent,
    m.primary_role,
    t.matches_played,
    t.kd_ratio,
    t.adr,
    t.acs,
    t.headshot_ratio
FROM player_totals t
LEFT JOIN most_played m ON m.player_name = t.player_name AND m.rn = 1
ORDER BY t.kd_ratio DESC
```

```sql recent_match_feed
SELECT 
    date_format(match_start_timestamp, 'yyyy-MM-dd HH:mm') AS match_time,
    map_name,
    match_outcome,
    CONCAT(our_team_rounds_won, ' - ', opponent_rounds_won) AS score,
    match_mvp_player AS mvp,
    game_duration_minutes AS duration_mins
FROM valorant.gold.gold_match_summary
WHERE match_date {{date_filter.between}}
ORDER BY match_start_timestamp DESC
LIMIT 15
```

---

## 🏆 Key Performance Indicators

{% row %}
  {% big_value
    data="kpi_summary"
    value="sum(total_matches)"
    title="Total Matches Played"
  /%}

  {% big_value
    data="kpi_summary"
    value="avg(win_rate_ratio)"
    title="Match Win Rate"
    fmt="pct1"
  /%}

  {% big_value
    data="kpi_summary"
    value="sum(rounds_won)"
    title="Rounds Won"
  /%}

  {% big_value
    data="kpi_summary"
    value="sum(net_differential)"
    title="Net Round Differential"
  /%}
{% /row %}

```sql starting_side_kpis
WITH starts AS (
    SELECT
        m.is_our_team_win,
        s.starting_side
    FROM valorant.gold.gold_match_summary m
    JOIN (
        SELECT match_id, our_team_side AS starting_side
        FROM valorant.silver.fact_round
        WHERE round_number = 1
    ) s ON s.match_id = m.match_id
    WHERE m.match_date {{date_filter.between}}
)
SELECT
    SUM(CASE WHEN starting_side = 'Attack' THEN 1 ELSE 0 END) AS atk_starts,
    SUM(CASE WHEN starting_side = 'Attack' AND is_our_team_win = true THEN 1 ELSE 0 END) AS atk_wins,
    SUM(CASE WHEN starting_side = 'Attack' AND is_our_team_win = true THEN 1 ELSE 0 END) * 1.0 / NULLIF(SUM(CASE WHEN starting_side = 'Attack' THEN 1 ELSE 0 END), 0) AS atk_start_win_ratio,
    SUM(CASE WHEN starting_side = 'Defense' THEN 1 ELSE 0 END) AS def_starts,
    SUM(CASE WHEN starting_side = 'Defense' AND is_our_team_win = true THEN 1 ELSE 0 END) AS def_wins,
    SUM(CASE WHEN starting_side = 'Defense' AND is_our_team_win = true THEN 1 ELSE 0 END) * 1.0 / NULLIF(SUM(CASE WHEN starting_side = 'Defense' THEN 1 ELSE 0 END), 0) AS def_start_win_ratio
FROM starts
```

### ⚔️ Coin Toss Impact — Starting Side Win Rates (All Maps)

{% row %}
  {% big_value
    data="starting_side_kpis"
    value="avg(atk_start_win_ratio)"
    title="Win % Starting on Attack"
    fmt="pct1"
  /%}

  {% big_value
    data="starting_side_kpis"
    value="sum(atk_starts)"
    title="Attack Starts"
    fmt="num0"
  /%}

  {% big_value
    data="starting_side_kpis"
    value="avg(def_start_win_ratio)"
    title="Win % Starting on Defense"
    fmt="pct1"
  /%}

  {% big_value
    data="starting_side_kpis"
    value="sum(def_starts)"
    title="Defense Starts"
    fmt="num0"
  /%}
{% /row %}

---

## 📈 Form & Map Pool Analysis

{% row %}
  {% combo_chart
    data="weekly_trend"
    x="week_label"
    title="Weekly Match Results & Win Rate Trend"
    y_fmt="num0"
    y2_fmt="pct1"
  %}
    {% bar y="matches_won" /%}
    {% bar y="matches_lost" /%}
    {% line y="win_rate_ratio" axis="y2" /%}
  {% /combo_chart %}

  {% combo_chart
    data="map_dominance"
    x="map_name"
    title="Map Performance (Wins vs. Losses)"
  %}
    {% bar y="matches_won" /%}
    {% bar y="matches_lost" /%}
  {% /combo_chart %}
{% /row %}

---

## 👑 Core Squad Leaderboard & Efficiency Ratings

{% table data="core_squad_leaderboard" %}
  {% dimension value="player_name" title="Player" /%}
  {% dimension value="primary_agent" title="Top Agent" /%}
  {% dimension value="primary_role" title="Role" /%}
  {% measure value="sum(matches_played)" title="Matches" /%}
  {% measure value="avg(kd_ratio)" title="K/D Ratio" /%}
  {% measure value="avg(adr)" title="ADR" /%}
  {% measure value="avg(acs)" title="ACS" /%}
  {% measure value="avg(headshot_ratio)" title="HS %" fmt="pct1" /%}
{% /table %}

---

## ⏱️ Recent Match History Feed (Last 15 Matches)

{% table data="recent_match_feed" repeat_values=true %}
  {% dimension value="match_time" title="Date / Time" /%}
  {% dimension value="map_name" title="Map" /%}
  {% dimension value="match_outcome" title="Outcome" /%}
  {% dimension value="score" title="Final Score" /%}
  {% dimension value="mvp" title="Match MVP" /%}
  {% dimension value="duration_mins" title="Duration (Mins)" /%}
{% /table %}

