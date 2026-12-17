# Test results, config r128_reg0.05_it20

## Rating error

| rows | rows_with_prediction | dropped_rows | dropped_share | rmse | mae |
|---|---|---|---|---|---|
| 152339 | 149843 | 2496 | 0.0164 | 0.8767 | 0.6761 |

## Ranking and coverage (same test users)

| method | p_at_10 | r_at_10 | map_at_10 | user_coverage | list_coverage | catalog_coverage | top10_seconds |
|---|---|---|---|---|---|---|---|
| ALS | 0.0228 | 0.0301 | 0.0142 | 0.9997 | 0.9984 | 0.2139 | 10.4805 |
| Popularity | 0.0426 | 0.0588 | 0.0325 | 1.0000 | 1.0000 | 0.0135 | 5.0348 |
| ALS + fallback | 0.0228 | 0.0301 | 0.0142 | 1.0000 | 1.0000 | 0.2147 | 17.1906 |
| Popularity, history hidden | 0.0235 | 0.0399 | 0.0166 | 1.0000 | 1.0000 | 0.0008 | n/a |

## By history group

| method | group | n_users | n_users_no_relevant | p_at_10 | r_at_10 | map_at_10 | user_coverage | list_coverage | applicable |
|---|---|---|---|---|---|---|---|---|---|
| ALS | sufficient | 5005 | 79 | 0.0266 | 0.0253 | 0.0130 | 0.9996 | 0.9978 | yes |
| ALS | rare | 1919 | 140 | 0.0128 | 0.0433 | 0.0174 | 1.0000 | 1.0000 | yes |
| ALS | cold | 0 | 0 | n/a | n/a | n/a | n/a | n/a | no (empty group) |
| Popularity | sufficient | 5005 | 79 | 0.0493 | 0.0479 | 0.0300 | 1.0000 | 1.0000 | yes |
| Popularity | rare | 1919 | 140 | 0.0254 | 0.0891 | 0.0397 | 1.0000 | 1.0000 | yes |
| Popularity | cold | 0 | 0 | n/a | n/a | n/a | n/a | n/a | no (empty group) |
| ALS + fallback | sufficient | 5005 | 79 | 0.0267 | 0.0254 | 0.0131 | 1.0000 | 1.0000 | yes |
| ALS + fallback | rare | 1919 | 140 | 0.0128 | 0.0433 | 0.0174 | 1.0000 | 1.0000 | yes |
| ALS + fallback | cold | 0 | 0 | n/a | n/a | n/a | n/a | n/a | no (empty group) |
| Popularity, history hidden | sufficient | 5005 | 79 | 0.0246 | 0.0283 | 0.0129 | 1.0000 | 1.0000 | yes |
| Popularity, history hidden | rare | 1919 | 140 | 0.0205 | 0.0721 | 0.0269 | 1.0000 | 1.0000 | yes |
| Popularity, history hidden | cold | 0 | 0 | n/a | n/a | n/a | n/a | n/a | no (empty group) |
