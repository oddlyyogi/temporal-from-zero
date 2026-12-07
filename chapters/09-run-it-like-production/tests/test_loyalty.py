from orderflow.loyalty import tier_for


def test_tier_boundaries():
    assert tier_for(0) == "bronze"
    assert tier_for(999) == "bronze"
    assert tier_for(1_000) == "silver"
    assert tier_for(5_000) == "gold"
