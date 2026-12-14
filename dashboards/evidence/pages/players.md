---
title: Player Profiles & Agent Mastery
description: Dedicated individual player command center, complete agent pool breakdown, weapon lethality, and match history logs.
---

# 👤 Player Command Center & Tactical Dossiers

Select any squad member from the dropdown to inspect their dossier for the chosen date range — including every agent they played in that period, weapon lethality (all-time), and match-by-match history. Use the date range picker below the player dropdown to compare form across periods (default: all time).

```sql player_dropdown_list
SELECT 
    current_display_name AS player_name,
    CONCAT(current_display_name, ' (', most_played_agent_role, ' — ', total_matches_played, ' Matches)') AS player_label
FROM valorant.gold.gold_player_overall_summary
WHERE total_matches_played >= 10
ORDER BY total_matches_played DESC
```

```sql all_players_data
WITH filtered AS (
    SELECT *
    FROM valorant.gold.gold_player_match_performance
    WHERE match_date {{date_filter.between}}
),
player_totals AS (
    SELECT
        player_puuid,
        current_display_name AS player_name,
        MAX(roster_role) AS roster_role,
        CAST(MAX(CAST(is_core_team AS INT)) AS BOOLEAN) AS is_core_team,
        COUNT(*) AS total_matches_played,
        SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) AS matches_won,
        ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 1.0 / COUNT(*), 3) AS match_win_ratio,
        SUM(kills) AS total_kills,
        SUM(deaths) AS total_deaths,
        SUM(assists) AS total_assists,
        ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS career_kd_ratio,
        SUM(kills) - SUM(deaths) AS career_kill_differential,
        ROUND(AVG(average_combat_score), 1) AS career_avg_acs,
        ROUND(AVG(average_damage_per_round), 1) AS career_avg_adr,
        ROUND(AVG(headshot_pct) / 100.0, 3) AS headshot_ratio,
        SUM(CASE WHEN is_match_mvp = true THEN 1 ELSE 0 END) AS match_mvp_count,
        SUM(CASE WHEN is_team_top_fragger = true THEN 1 ELSE 0 END) AS team_top_fragger_count
    FROM filtered
    GROUP BY player_puuid, current_display_name
),
agent_counts AS (
    SELECT
        player_puuid,
        agent_name,
        agent_role,
        MAX(agent_icon_url) AS agent_icon_url,
        COUNT(*) AS agent_picks,
        ROW_NUMBER() OVER (PARTITION BY player_puuid ORDER BY COUNT(*) DESC, agent_name ASC) AS rn
    FROM filtered
    GROUP BY player_puuid, agent_name, agent_role
),
most_played AS (
    SELECT
        player_puuid,
        agent_name AS most_played_agent,
        agent_role AS most_played_agent_role,
        agent_icon_url AS most_played_agent_icon_url,
        agent_picks AS most_played_agent_matches
    FROM agent_counts
    WHERE rn = 1
)
SELECT
    t.player_name,
    t.roster_role,
    t.is_core_team,
    t.total_matches_played,
    t.matches_won,
    t.match_win_ratio,
    t.total_kills,
    t.total_deaths,
    t.total_assists,
    t.career_kd_ratio,
    t.career_kill_differential,
    t.career_avg_acs,
    t.career_avg_adr,
    t.headshot_ratio,
    m.most_played_agent,
    m.most_played_agent_role,
    m.most_played_agent_icon_url,
    m.most_played_agent_matches,
    t.match_mvp_count,
    t.team_top_fragger_count
FROM player_totals t
LEFT JOIN most_played m ON t.player_puuid = m.player_puuid
ORDER BY t.total_matches_played DESC
```

```sql player_agent_pool
SELECT
    current_display_name AS player_name,
    agent_name,
    agent_role,
    MAX(agent_icon_url) AS agent_icon_url,
    COUNT(*) AS matches_played,
    SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) AS matches_won,
    SUM(CASE WHEN is_match_win = false THEN 1 ELSE 0 END) AS matches_lost,
    ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 1.0 / COUNT(*), 3) AS win_rate_ratio,
    ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS win_pct_num,
    ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS kd_ratio,
    ROUND(AVG(average_combat_score), 1) AS avg_acs,
    ROUND(AVG(average_damage_per_round), 1) AS avg_adr,
    ROUND(AVG(headshot_pct) / 100.0, 3) AS hs_ratio
FROM valorant.gold.gold_player_match_performance
WHERE match_date {{date_filter.between}}
GROUP BY current_display_name, agent_name, agent_role
ORDER BY matches_played DESC
```

```sql player_weapons
SELECT 
    o.current_display_name AS player_name,
    c.weapon_name,
    c.weapon_category,
    c.total_kills,
    c.kill_share_pct / 100.0 AS kill_share_ratio,
    c.weapon_round_win_pct / 100.0 AS win_rate_ratio,
    c.weapon_headshot_pct / 100.0 AS hs_ratio,
    c.first_bloods_secured AS first_bloods
FROM valorant.gold.gold_combat_performance c
JOIN valorant.gold.gold_player_overall_summary o ON c.player_puuid = o.player_puuid
WHERE c.total_kills > 0
ORDER BY c.total_kills DESC
```

```sql player_recent_matches
SELECT 
    current_display_name AS player_name,
    match_date,
    map_name,
    agent_name,
    match_outcome,
    score_display,
    ROUND(average_combat_score, 0) AS acs,
    ROUND(kill_death_ratio, 2) AS match_kd,
    kills,
    deaths,
    assists,
    headshot_pct / 100.0 AS match_hs_ratio,
    is_match_mvp
FROM valorant.gold.gold_player_match_performance
WHERE match_date {{date_filter.between}}
ORDER BY match_date DESC
LIMIT 500
```

---

## 🎯 Select Player to Inspect

{% dropdown 
    id="player_filter" 
    data="player_dropdown_list" 
    value_column="player_name" 
    label_column="player_label"
    select_first=true 
    title="Choose Squad Member" 
/%}

{% range_calendar
    id="date_filter"
    title="Match Date Range"
    default_range="all time"
/%}

---

## 🪪 Combat Scorecard (Selected Date Range)

{% row %}
  {% big_value
    data="all_players_data"
    value="sum(total_matches_played)"
    title="Matches Played"
    fmt="num0"
    filters=["player_filter"]
  /%}

  {% big_value
    data="all_players_data"
    value="avg(match_win_ratio)"
    title="Win Rate"
    fmt="pct1"
    filters=["player_filter"]
  /%}

  {% big_value
    data="all_players_data"
    value="avg(career_kd_ratio)"
    title="K/D Ratio"
    fmt="num2"
    filters=["player_filter"]
  /%}

  {% big_value
    data="all_players_data"
    value="avg(career_avg_acs)"
    title="Avg Combat Score (ACS)"
    fmt="num1"
    filters=["player_filter"]
  /%}

  {% big_value
    data="all_players_data"
    value="avg(career_avg_adr)"
    title="Avg Damage / Round (ADR)"
    fmt="num1"
    filters=["player_filter"]
  /%}

  {% big_value
    data="all_players_data"
    value="avg(headshot_ratio)"
    title="Headshot Accuracy"
    fmt="pct1"
    filters=["player_filter"]
  /%}
{% /row %}

{% row %}
  {% table data="all_players_data" filters=["player_filter"] %}
    {% dimension value="player_name" title="Player" /%}
    {% dimension value="most_played_agent_role" title="Primary Role" /%}
    {% measure value="sum(match_mvp_count)" title="🏆 Match MVPs" fmt="num0" /%}
    {% measure value="sum(team_top_fragger_count)" title="🥇 Team MVPs" fmt="num0" /%}
  {% /table %}
{% /row %}

---

## 🎭 Complete Agent Pool (Selected Player, Selected Period)

Every agent this player picked in the selected date range — showing full individual stats, K/D, win rates, and ACS:


{% row %}
  {% bar_chart
    data="player_agent_pool"
    x="agent_name"
    y="matches_played"
    title="Matches Played by Agent"
    order="matches_played desc"
    filters=["player_filter"]
  /%}

  {% bar_chart
    data="player_agent_pool"
    x="agent_name"
    y="win_rate_ratio"
    title="Win Rate % by Agent"
    y_fmt="pct1"
    order="matches_played desc"
    filters=["player_filter"]
  /%}
{% /row %}

{% table data="player_agent_pool" filters=["player_filter"] repeat_values=true %}
  {% dimension value="agent_name" title="Agent" /%}
  {% dimension value="agent_role" title="Role" /%}
  {% measure value="sum(matches_played)" title="Played" fmt="num0" /%}
  {% measure value="sum(matches_won)" title="Wins" fmt="num0" /%}
  {% measure value="sum(matches_lost)" title="Losses" fmt="num0" /%}
  {% measure value="avg(win_rate_ratio)" title="Win %" fmt="pct1" /%}
  {% measure value="avg(kd_ratio)" title="K/D" fmt="num2" /%}
  {% measure value="avg(avg_acs)" title="ACS" fmt="num1" /%}
  {% measure value="avg(avg_adr)" title="ADR" fmt="num1" /%}
  {% measure value="avg(hs_ratio)" title="HS %" fmt="pct1" /%}
{% /table %}

---

## 🔫 Weapon Lethality for Selected Player (All-Time)

Weapons that this squad member secures the most kills and victories with. *All-time career view — not affected by the date range above.*

{% table data="player_weapons" filters=["player_filter"] repeat_values=true %}
  {% dimension value="weapon_name" title="Weapon" /%}
  {% dimension value="weapon_category" title="Category" /%}
  {% measure value="sum(total_kills)" title="Fatal Kills" fmt="num0" /%}
  {% measure value="avg(kill_share_ratio)" title="Kill Share %" fmt="pct1" /%}
  {% measure value="avg(win_rate_ratio)" title="Round Win %" fmt="pct1" /%}
  {% measure value="avg(hs_ratio)" title="Headshot %" fmt="pct1" /%}
  {% measure value="sum(first_bloods)" title="First Bloods" fmt="num0" /%}
{% /table %}

---

## ⏱️ Recent Match History Log for Selected Player

Recent competitive matches played by this squad member:

{% table data="player_recent_matches" filters=["player_filter"] repeat_values=true %}
  {% dimension value="match_date" title="Date" /%}
  {% dimension value="map_name" title="Map" /%}
  {% dimension value="agent_name" title="Agent" /%}
  {% dimension value="match_outcome" title="Outcome" /%}
  {% dimension value="score_display" title="Score" /%}
  {% measure value="avg(acs)" title="ACS" fmt="num0" /%}
  {% measure value="avg(match_kd)" title="K/D" fmt="num2" /%}
  {% measure value="sum(kills)" title="K" fmt="num0" /%}
  {% measure value="sum(deaths)" title="D" fmt="num0" /%}
  {% measure value="sum(assists)" title="A" fmt="num0" /%}
  {% measure value="avg(match_hs_ratio)" title="HS %" fmt="pct1" /%}
{% /table %}

---

## 👑 Full Squad Roster Leaderboard (Selected Date Range)

Compare all active squad members side-by-side over the selected period:

{% table data="all_players_data" repeat_values=true %}
  {% dimension value="player_name" title="Player" /%}
  {% dimension value="most_played_agent_role" title="Primary Role" /%}
  {% dimension value="most_played_agent" title="Top Agent" /%}
  {% measure value="sum(total_matches_played)" title="Matches" fmt="num0" /%}
  {% measure value="avg(match_win_ratio)" title="Win %" fmt="pct1" /%}
  {% measure value="avg(career_kd_ratio)" title="K/D" fmt="num2" /%}
  {% measure value="avg(career_avg_acs)" title="ACS" fmt="num1" /%}
  {% measure value="avg(career_avg_adr)" title="ADR" fmt="num1" /%}
  {% measure value="avg(headshot_ratio)" title="HS %" fmt="pct1" /%}
  {% measure value="sum(match_mvp_count)" title="MVPs" fmt="num0" /%}
{% /table %}
