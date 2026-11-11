-- Etape 3 : silver -> gold avec Trino (catalogue lakehouse = Polaris).
-- Les instructions sont separees par ";" et executees dans l'ordre par 03_trino_gold.py.

CREATE SCHEMA IF NOT EXISTS lakehouse.bike_gold;

-- Profil horaire : locations moyennes par type de jour, heure et meteo, pour chaque type d'usager
CREATE OR REPLACE TABLE lakehouse.bike_gold.hourly_profile AS
SELECT h.day_type, h.hr, h.weather_group, t.user_type,
       count(*)       AS n_hours,
       avg(t.rentals) AS avg_rentals
FROM lakehouse.bike_silver.hourly AS h
CROSS JOIN UNNEST(ARRAY['casual', 'registered', 'total'],
                  ARRAY[h.casual, h.registered, h.cnt]) AS t(user_type, rentals)
GROUP BY h.day_type, h.hr, h.weather_group, t.user_type;

-- Jeu de donnees final : effet de la meteo a heure et type de jour egaux.
-- expected_if_clear = locations attendues pour ces memes heures si le temps avait ete clair
-- (moyenne "clair" de la meme heure et du meme type de jour, ponderee par le nombre d'heures).
CREATE OR REPLACE TABLE lakehouse.bike_gold.weather_impact AS
WITH clear AS (
    SELECT day_type, hr, user_type, avg_rentals AS clear_avg
    FROM lakehouse.bike_gold.hourly_profile
    WHERE weather_group = 'clear'
)
SELECT p.day_type, p.user_type, p.weather_group,
       sum(p.n_hours)                                                        AS n_hours,
       round(sum(p.n_hours * p.avg_rentals) / sum(p.n_hours), 2)             AS avg_rentals_per_hour,
       round(sum(p.n_hours * c.clear_avg) / sum(p.n_hours), 2)               AS expected_if_clear,
       round(100 * (sum(p.n_hours * p.avg_rentals)
                    / sum(p.n_hours * c.clear_avg) - 1), 1)                  AS pct_change_vs_clear
FROM lakehouse.bike_gold.hourly_profile AS p
JOIN clear AS c ON c.day_type = p.day_type AND c.hr = p.hr AND c.user_type = p.user_type
GROUP BY p.day_type, p.user_type, p.weather_group;
