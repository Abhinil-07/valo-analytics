---
title: Player Head-to-Head Comparison
description: Direct dual-player tactical duel, end-to-end combat scorecard, map-by-map rotation efficiency, agent pool mastery, and role dominance.
---

# ⚔️ Player Head-to-Head Duel & Tactical Synergy

Directly compare two squad members across all combat metrics, map proficiencies, agent mastery, and tactical role performance for the selected date range (default: all time) to optimize roster rotations.

```sql player_list_a
SELECT 
    current_display_name AS player_name,
    CONCAT(current_display_name, ' (', most_played_agent_role, ' — ', total_matches_played, ' Matches)') AS player_label
FROM valorant.gold.gold_player_overall_summary
WHERE total_matches_played >= 5
ORDER BY total_matches_played DESC
```

```sql player_list_b
SELECT 
    current_display_name AS player_name,
    CONCAT(current_display_name, ' (', most_played_agent_role, ' — ', total_matches_played, ' Matches)') AS player_label
FROM valorant.gold.gold_player_overall_summary
WHERE total_matches_played >= 5
ORDER BY total_matches_played DESC
```

```sql player_overall_dossier
SELECT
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
    ROUND(AVG(bodyshot_pct) / 100.0, 3) AS bodyshot_ratio,
    ROUND(AVG(legshot_pct) / 100.0, 3) AS legshot_ratio,
    SUM(CASE WHEN is_match_mvp = true THEN 1 ELSE 0 END) AS match_mvp_count,
    SUM(CASE WHEN is_team_top_fragger = true THEN 1 ELSE 0 END) AS team_top_fragger_count
FROM valorant.gold.gold_player_match_performance
WHERE match_date {{date_filter.between}}
GROUP BY player_puuid, current_display_name
```

```sql player_maps_dossier
SELECT 
    current_display_name AS player_name,
    map_name,
    COUNT(DISTINCT match_id) AS map_matches,
    SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) AS map_wins,
    SUM(CASE WHEN is_match_win = false THEN 1 ELSE 0 END) AS map_losses,
    ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 1.0 / COUNT(DISTINCT match_id), 3) AS map_win_ratio,
    ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS map_kd_ratio,
    ROUND(AVG(average_combat_score), 1) AS map_avg_acs,
    ROUND(AVG(average_damage_per_round), 1) AS map_avg_adr,
    ROUND(AVG(headshot_pct) / 100.0, 3) AS map_hs_ratio
FROM valorant.gold.gold_player_match_performance
WHERE match_date {{date_filter.between}}
GROUP BY current_display_name, map_name
ORDER BY map_matches DESC
```

```sql player_agents_dossier
SELECT 
    current_display_name AS player_name,
    agent_name,
    agent_role,
    COUNT(DISTINCT match_id) AS agent_matches,
    SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) AS agent_wins,
    ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 1.0 / COUNT(DISTINCT match_id), 3) AS agent_win_ratio,
    ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS agent_kd_ratio,
    ROUND(AVG(average_combat_score), 1) AS agent_avg_acs,
    ROUND(AVG(average_damage_per_round), 1) AS agent_avg_adr,
    ROUND(AVG(headshot_pct) / 100.0, 3) AS agent_hs_ratio
FROM valorant.gold.gold_player_match_performance
WHERE match_date {{date_filter.between}}
GROUP BY current_display_name, agent_name, agent_role
ORDER BY agent_matches DESC
```

```sql player_roles_dossier
SELECT 
    current_display_name AS player_name,
    agent_role,
    COUNT(DISTINCT match_id) AS role_matches,
    SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) AS role_wins,
    ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 1.0 / COUNT(DISTINCT match_id), 3) AS role_win_ratio,
    ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS role_kd_ratio,
    ROUND(AVG(average_combat_score), 1) AS role_avg_acs,
    ROUND(AVG(average_damage_per_round), 1) AS role_avg_adr
FROM valorant.gold.gold_player_match_performance
WHERE match_date {{date_filter.between}}
GROUP BY current_display_name, agent_role
ORDER BY role_matches DESC
```

```sql squad_rotation_matrix
WITH player_map_summary AS (
    SELECT 
        map_name,
        current_display_name AS player_name,
        COUNT(DISTINCT match_id) AS matches_played,
        ROUND(SUM(CASE WHEN is_match_win = true THEN 1 ELSE 0 END) * 100.0 / COUNT(DISTINCT match_id), 1) AS win_pct,
        ROUND(SUM(kills) * 1.0 / NULLIF(SUM(deaths), 0), 2) AS kd_ratio,
        ROUND(AVG(average_combat_score), 1) AS avg_acs
    FROM valorant.gold.gold_player_match_performance
    WHERE match_date {{date_filter.between}}
    GROUP BY map_name, current_display_name
    HAVING matches_played >= 3
),
ranked_players AS (
    SELECT 
        map_name,
        player_name,
        matches_played,
        win_pct,
        kd_ratio,
        avg_acs,
        ROW_NUMBER() OVER (PARTITION BY map_name ORDER BY win_pct DESC, kd_ratio DESC) AS win_rank,
        ROW_NUMBER() OVER (PARTITION BY map_name ORDER BY avg_acs DESC) AS frag_rank
    FROM player_map_summary
)
SELECT 
    w.map_name,
    CONCAT(w.player_name, ' (', CAST(w.win_pct AS STRING), '% Win Rate in ', w.matches_played, ' Games)') AS highest_winrate_player,
    CONCAT(f.player_name, ' (', CAST(f.avg_acs AS STRING), ' ACS, ', f.kd_ratio, ' K/D)') AS highest_impact_fragger
FROM (SELECT * FROM ranked_players WHERE win_rank = 1) w
JOIN (SELECT * FROM ranked_players WHERE frag_rank = 1) f ON w.map_name = f.map_name
ORDER BY w.map_name ASC
```

---

## 🎯 Select Players to Duel

{% row %}
  {% dropdown 
      id="player_a" 
      data="player_list_a" 
      value_column="player_name" 
      label_column="player_label"
      select_first=true 
      title="🔵 Choose Player 1" 
  /%}

  {% dropdown 
      id="player_b" 
      data="player_list_b" 
      value_column="player_name" 
      label_column="player_label"
      title="🔴 Choose Player 2" 
  /%}
{% /row %}

{% range_calendar
    id="date_filter"
    title="Match Date Range"
    default_range="all time"
/%}

---

## 🥊 Head-to-Head Combat Scorecard (Selected Date Range)

Side-by-side comparison across impact, accuracy, and tactical clutch ratings for the chosen period:

{% row %}
  {% table data="player_overall_dossier" filters=["player_a"] %}
    {% dimension value="player_name" title="🔵 Player 1" /%}
    {% dimension value="roster_role" title="Roster Role" /%}
    {% measure value="sum(total_matches_played)" title="Matches" fmt="num0" /%}
    {% measure value="avg(match_win_ratio)" title="Win %" fmt="pct1" /%}
    {% measure value="avg(career_kd_ratio)" title="K/D" fmt="num2" /%}
    {% measure value="avg(career_avg_acs)" title="Avg ACS" fmt="num1" /%}
    {% measure value="avg(career_avg_adr)" title="Avg ADR" fmt="num1" /%}
    {% measure value="avg(headshot_ratio)" title="HS %" fmt="pct1" /%}
    {% measure value="sum(match_mvp_count)" title="MVPs" fmt="num0" /%}
  {% /table %}

  {% table data="player_overall_dossier" filters=["player_b"] %}
    {% dimension value="player_name" title="🔴 Player 2" /%}
    {% dimension value="roster_role" title="Roster Role" /%}
    {% measure value="sum(total_matches_played)" title="Matches" fmt="num0" /%}
    {% measure value="avg(match_win_ratio)" title="Win %" fmt="pct1" /%}
    {% measure value="avg(career_kd_ratio)" title="K/D" fmt="num2" /%}
    {% measure value="avg(career_avg_acs)" title="Avg ACS" fmt="num1" /%}
    {% measure value="avg(career_avg_adr)" title="Avg ADR" fmt="num1" /%}
    {% measure value="avg(headshot_ratio)" title="HS %" fmt="pct1" /%}
    {% measure value="sum(match_mvp_count)" title="MVPs" fmt="num0" /%}
  {% /table %}
{% /row %}

{% row %}
  {% big_value
    data="player_overall_dossier"
    value="career_kd_ratio"
    title="🔵 Player 1 K/D"
    fmt="num2"
    filters=["player_a"]
  /%}

  {% big_value
    data="player_overall_dossier"
    value="career_avg_acs"
    title="🔵 Player 1 Avg ACS"
    fmt="num1"
    filters=["player_a"]
  /%}

  {% big_value
    data="player_overall_dossier"
    value="career_kd_ratio"
    title="🔴 Player 2 K/D"
    fmt="num2"
    filters=["player_b"]
  /%}

  {% big_value
    data="player_overall_dossier"
    value="career_avg_acs"
    title="🔴 Player 2 Avg ACS"
    fmt="num1"
    filters=["player_b"]
  /%}
{% /row %}

---

## 🗺️ Map-by-Map Performance Comparison & Rotation Decider

Compare both players' efficiency on every map to make data-backed substitution and rotation decisions:

{% row %}
  {% table data="player_maps_dossier" filters=["player_a"] repeat_values=true %}
    {% dimension value="map_name" title="🔵 Player 1 Map" /%}
    {% measure value="sum(map_matches)" title="Games" fmt="num0" /%}
    {% measure value="sum(map_wins)" title="Wins" fmt="num0" /%}
    {% measure value="avg(map_win_ratio)" title="Win %" fmt="pct1" /%}
    {% measure value="avg(map_kd_ratio)" title="K/D" fmt="num2" /%}
    {% measure value="avg(map_avg_acs)" title="Avg ACS" fmt="num1" /%}
    {% measure value="avg(map_hs_ratio)" title="HS %" fmt="pct1" /%}
  {% /table %}

  {% table data="player_maps_dossier" filters=["player_b"] repeat_values=true %}
    {% dimension value="map_name" title="🔴 Player 2 Map" /%}
    {% measure value="sum(map_matches)" title="Games" fmt="num0" /%}
    {% measure value="sum(map_wins)" title="Wins" fmt="num0" /%}
    {% measure value="avg(map_win_ratio)" title="Win %" fmt="pct1" /%}
    {% measure value="avg(map_kd_ratio)" title="K/D" fmt="num2" /%}
    {% measure value="avg(map_avg_acs)" title="Avg ACS" fmt="num1" /%}
    {% measure value="avg(map_hs_ratio)" title="HS %" fmt="pct1" /%}
  {% /table %}
{% /row %}

---

## 🎭 Agent Pool Mastery Comparison

Compare both players across their deployed agent pools to see who pilots which agent with higher impact:

{% row %}
  {% table data="player_agents_dossier" filters=["player_a"] repeat_values=true %}
    {% dimension value="agent_name" title="🔵 Player 1 Agent" /%}
    {% dimension value="agent_role" title="Role" /%}
    {% measure value="sum(agent_matches)" title="Picks" fmt="num0" /%}
    {% measure value="avg(agent_win_ratio)" title="Win %" fmt="pct1" /%}
    {% measure value="avg(agent_kd_ratio)" title="K/D" fmt="num2" /%}
    {% measure value="avg(agent_avg_acs)" title="Avg ACS" fmt="num1" /%}
    {% measure value="avg(agent_hs_ratio)" title="HS %" fmt="pct1" /%}
  {% /table %}

  {% table data="player_agents_dossier" filters=["player_b"] repeat_values=true %}
    {% dimension value="agent_name" title="🔴 Player 2 Agent" /%}
    {% dimension value="agent_role" title="Role" /%}
    {% measure value="sum(agent_matches)" title="Picks" fmt="num0" /%}
    {% measure value="avg(agent_win_ratio)" title="Win %" fmt="pct1" /%}
    {% measure value="avg(agent_kd_ratio)" title="K/D" fmt="num2" /%}
    {% measure value="avg(agent_avg_acs)" title="Avg ACS" fmt="num1" /%}
    {% measure value="avg(agent_hs_ratio)" title="HS %" fmt="pct1" /%}
  {% /table %}
{% /row %}

---

## 🛡️ Tactical Role Mastery (Duelist / Initiator / Controller / Sentinel)

Evaluate tactical archetype versatility and win rates between both players:

{% row %}
  {% table data="player_roles_dossier" filters=["player_a"] repeat_values=true %}
    {% dimension value="agent_role" title="🔵 Player 1 Role" /%}
    {% measure value="sum(role_matches)" title="Picks" fmt="num0" /%}
    {% measure value="avg(role_win_ratio)" title="Role Win %" fmt="pct1" /%}
    {% measure value="avg(role_kd_ratio)" title="Role K/D" fmt="num2" /%}
    {% measure value="avg(role_avg_acs)" title="Avg ACS" fmt="num1" /%}
  {% /table %}

  {% table data="player_roles_dossier" filters=["player_b"] repeat_values=true %}
    {% dimension value="agent_role" title="🔴 Player 2 Role" /%}
    {% measure value="sum(role_matches)" title="Picks" fmt="num0" /%}
    {% measure value="avg(role_win_ratio)" title="Role Win %" fmt="pct1" /%}
    {% measure value="avg(role_kd_ratio)" title="Role K/D" fmt="num2" /%}
    {% measure value="avg(role_avg_acs)" title="Avg ACS" fmt="num1" /%}
  {% /table %}
{% /row %}

---

## 🏆 Master Squad Map Rotation Guide (All Core Members)

Quick-reference squad guide detailing which team member has the absolute highest win rate and fragger rating on each terrain:

{% table data="squad_rotation_matrix" repeat_values=true %}
  {% dimension value="map_name" title="Map" /%}
  {% dimension value="highest_winrate_player" title="🥇 Highest Win Rate Specialist" /%}
  {% dimension value="highest_impact_fragger" title="🎯 Top Fragger & ACS Leader" /%}
{% /table %}
