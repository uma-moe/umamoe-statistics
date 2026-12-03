WITH members AS (
 SELECT t.owner_key,t.member_card_ids[i] AS card,t.member_chara_ids[i] AS chara,t.member_styles[i] AS style
 FROM simulation_teams t CROSS JOIN LATERAL generate_subscripts(t.member_card_ids,1) AS member(i)
 WHERE t.snapshot_id=$1
)
SELECT card,chara,style,count(DISTINCT owner_key)::int AS players
FROM members GROUP BY GROUPING SETS ((card,chara,style),(card,chara),());
