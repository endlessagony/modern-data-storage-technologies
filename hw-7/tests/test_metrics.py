import pytest

from src.evaluate import summarize, user_metrics

K = 10


@pytest.fixture
def case(spark):
    # user 1: 2-item list, both relevant; user 2: hits at ranks 1 and 3, 2 relevant total;
    # user 3: relevant movies but no list; user 4: list, no relevant movies.
    recs = spark.createDataFrame(
        [(1, 11, 1), (1, 12, 2), (2, 21, 1), (2, 22, 2), (2, 23, 3), (4, 41, 1)],
        "userId INT, movieId INT, rank INT")
    truth = spark.createDataFrame(
        [(1, 11, 5.0), (1, 12, 4.0), (2, 21, 4.5), (2, 23, 4.0), (2, 29, 2.0),
         (3, 31, 5.0), (4, 41, 3.0)],
        "userId INT, movieId INT, rating DOUBLE")
    users = truth.select("userId").distinct()
    return {r["userId"]: r for r in user_metrics(recs, truth, users, K, 4.0).collect()}, \
        summarize(user_metrics(recs, truth, users, K, 4.0), K)


def test_precision_denominator_is_always_k(case):
    per_user, _ = case
    assert per_user[1]["p_at_k"] == pytest.approx(0.2)   # 2 hits / 10, not 2 / 2


def test_average_precision(case):
    per_user, _ = case
    assert per_user[2]["ap_at_k"] == pytest.approx((1 / 1 + 2 / 3) / 2)
    assert per_user[3]["ap_at_k"] == 0.0


def test_users_without_relevant_or_list(case):
    _, s = case
    assert s["n_users"] == 4 and s["n_users_no_relevant"] == 1
    assert s["p_at_10"] == pytest.approx((0.2 + 0.2 + 0 + 0) / 4)       # all 4 users
    assert s["r_at_10"] == pytest.approx((1 + 1 + 0) / 3)               # users 1-3 only
    assert s["user_coverage"] == pytest.approx(3 / 4)
    assert s["list_coverage"] == 0.0 and s["users_without_list"] == 1
