from pillar_selection import canonical_segment, select_representative_pillars


def candidate(station_id, point_id, latitude, longitude, segment):
    return {
        "station_id": station_id,
        "station_name": f"Station {station_id}",
        "station_latitude": 50.0,
        "station_longitude": 19.0,
        "pillar_point_id": point_id,
        "latitude": latitude,
        "longitude": longitude,
        "segment_data": segment,
    }


def test_canonical_segment_ignores_direction_and_small_coordinate_noise():
    forward = [[50.000001, 19.000001], [50.000002, 19.000002]]
    reverse = [[50.000004, 19.000004], [50.000003, 19.000003]]

    assert canonical_segment(forward) == canonical_segment(reverse)


def test_selection_is_balanced_and_prefers_distinct_segments():
    rows = [
        candidate(1, 11, 50.000, 19.000, [[50.000, 19.000], [50.001, 19.001]]),
        candidate(1, 12, 50.001, 19.001, [[50.001, 19.001], [50.000, 19.000]]),
        candidate(1, 13, 50.002, 19.002, [[50.002, 19.002], [50.003, 19.003]]),
        candidate(2, 21, 50.010, 19.010, [[50.010, 19.010], [50.011, 19.011]]),
        candidate(2, 22, 50.012, 19.012, [[50.012, 19.012], [50.013, 19.013]]),
        candidate(2, 23, 50.014, 19.014, [[50.014, 19.014], [50.015, 19.015]]),
        candidate(3, 31, 50.020, 19.020, [[50.020, 19.020], [50.021, 19.021]]),
        candidate(3, 32, 50.022, 19.022, [[50.022, 19.022], [50.023, 19.023]]),
        candidate(3, 33, 50.024, 19.024, [[50.024, 19.024], [50.025, 19.025]]),
    ]

    selected = select_representative_pillars(rows, target_total=6)

    assert len(selected) == 6
    assert len({point["pillar_point_id"] for point in selected}) == 6
    assert {station_id: sum(point["station_id"] == station_id for point in selected)
            for station_id in (1, 2, 3)} == {1: 2, 2: 2, 3: 2}
    for station_id in (1, 2, 3):
        signatures = [
            point["segment_signature"]
            for point in selected
            if point["station_id"] == station_id
        ]
        assert len(signatures) == len(set(signatures))


def test_remainder_slots_go_to_station_with_most_unique_segments():
    rows = []
    point_id = 1
    for station_id, segment_count in ((1, 3), (2, 2), (3, 1)):
        for segment_index in range(segment_count + 1):
            latitude = 50 + station_id / 100 + segment_index / 1000
            longitude = 19 + station_id / 100 + segment_index / 1000
            if segment_index < segment_count:
                segment = [[latitude, longitude], [latitude + 0.0001, longitude + 0.0001]]
            else:
                segment = [[50.5, 19.5], [50.5001, 19.5001]]
            rows.append(candidate(station_id, point_id, latitude, longitude, segment))
            point_id += 1

    selected = select_representative_pillars(rows, target_total=4)
    counts = {
        station_id: sum(point["station_id"] == station_id for point in selected)
        for station_id in (1, 2, 3)
    }

    assert counts == {1: 2, 2: 1, 3: 1}


def test_invalid_segments_remain_individual_fallback_candidates():
    rows = [
        candidate(1, 1, 50.0, 19.0, None),
        candidate(1, 2, 50.001, 19.001, []),
    ]

    selected = select_representative_pillars(rows, target_total=2)

    assert {point["pillar_point_id"] for point in selected} == {1, 2}
    assert all(not point["segment_valid"] for point in selected)
    assert all(point["segment_coordinates"] == [] for point in selected)
