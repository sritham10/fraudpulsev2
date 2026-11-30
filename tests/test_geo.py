from fraudpulse.geo import haversine_km


def test_same_point_is_zero_km():
    assert haversine_km(28.6139, 77.2090, 28.6139, 77.2090) == 0


def test_delhi_to_mumbai_is_about_1150_km():
    assert 1100 < haversine_km(28.6139, 77.2090, 19.0760, 72.8777) < 1200
