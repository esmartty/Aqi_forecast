import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any


EARTH_RADIUS_M = 6_371_000
TARGET_PILLAR_COUNT = 24


def _segment_coordinates(segment: Any) -> tuple[tuple[float, float], ...]:
    if segment is None or isinstance(segment, (str, bytes)):
        return ()

    coordinates = []
    try:
        for point in segment:
            if isinstance(point, (str, bytes)) or len(point) < 2:
                return ()
            latitude, longitude = float(point[0]), float(point[1])
            if not math.isfinite(latitude) or not math.isfinite(longitude):
                return ()
            coordinates.append((latitude, longitude))
    except (TypeError, ValueError, IndexError):
        return ()

    return tuple(coordinates)


def canonical_segment(segment: Any, decimals: int = 5) -> tuple | None:
    coordinates = _segment_coordinates(segment)
    if not coordinates:
        return None

    rounded = tuple(
        (round(latitude, decimals), round(longitude, decimals))
        for latitude, longitude in coordinates
    )
    return min(rounded, rounded[::-1])


def _distance_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1, lon1, lat2, lon2 = map(
        math.radians, (float(lat1), float(lon1), float(lat2), float(lon2))
    )
    delta_latitude = lat2 - lat1
    delta_longitude = lon2 - lon1
    haversine = (
        math.sin(delta_latitude / 2) ** 2
        + math.cos(lat1)
        * math.cos(lat2)
        * math.sin(delta_longitude / 2) ** 2
    )
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(min(1.0, haversine)))


def _stable_id(value: Any) -> str:
    return str(value)


def _spatial_order(
    candidates: list[dict[str, Any]],
    count: int,
    anchor: tuple[float, float],
) -> list[dict[str, Any]]:
    available = list(candidates)
    chosen = []

    while available and len(chosen) < count:
        if not chosen:
            best = min(
                available,
                key=lambda row: (
                    _distance_m(
                        row["latitude"], row["longitude"], anchor[0], anchor[1]
                    ),
                    not row["_segment_valid"],
                    _stable_id(row["pillar_point_id"]),
                ),
            )
        else:
            def rank(row: dict[str, Any]) -> tuple[float, bool, str]:
                nearest_selected = min(
                    _distance_m(
                        row["latitude"],
                        row["longitude"],
                        selected["latitude"],
                        selected["longitude"],
                    )
                    for selected in chosen
                )
                return (
                    -nearest_selected,
                    not row["_segment_valid"],
                    _stable_id(row["pillar_point_id"]),
                )

            best = min(available, key=rank)

        chosen.append(best)
        available.remove(best)

    return chosen


def select_representative_pillars(
    rows: Iterable[Mapping[str, Any]],
    target_total: int = TARGET_PILLAR_COUNT,
) -> list[dict[str, Any]]:
    if target_total < 1:
        raise ValueError("target_total must be positive")

    candidates = []
    seen_point_ids = set()
    for source in rows:
        row = dict(source)
        point_id = row.get("pillar_point_id")
        if point_id is None:
            raise ValueError("Every candidate must have a pillar_point_id")
        if point_id in seen_point_ids:
            continue
        seen_point_ids.add(point_id)

        try:
            latitude = float(row["latitude"])
            longitude = float(row["longitude"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Pillar point {point_id} has invalid coordinates") from exc
        if not math.isfinite(latitude) or not math.isfinite(longitude):
            raise ValueError(f"Pillar point {point_id} has invalid coordinates")
        if row.get("station_id") is None:
            raise ValueError(f"Pillar point {point_id} has no station_id")

        coordinates = _segment_coordinates(row.get("segment_data"))
        signature = canonical_segment(coordinates)
        row["_segment_coordinates"] = coordinates
        row["_segment_signature"] = signature
        row["_segment_valid"] = signature is not None
        row["_selection_key"] = (
            ("segment", signature)
            if signature is not None
            else ("point", point_id)
        )
        row["latitude"] = latitude
        row["longitude"] = longitude
        candidates.append(row)

    if len(candidates) < target_total:
        raise ValueError(
            f"Cannot select {target_total} distinct points from {len(candidates)} candidates"
        )

    station_rows: dict[Any, list[dict[str, Any]]] = defaultdict(list)
    for row in candidates:
        station_rows[row["station_id"]].append(row)

    station_ids = sorted(station_rows, key=_stable_id)
    point_capacity = {station_id: len(station_rows[station_id]) for station_id in station_ids}
    segment_capacity = {
        station_id: len(
            {row["_selection_key"] for row in station_rows[station_id]}
        )
        for station_id in station_ids
    }

    base = target_total // len(station_ids)
    quotas = {
        station_id: min(base, point_capacity[station_id])
        for station_id in station_ids
    }
    remaining = target_total - sum(quotas.values())
    priority = sorted(
        station_ids,
        key=lambda station_id: (
            -segment_capacity[station_id],
            -point_capacity[station_id],
            _stable_id(station_id),
        ),
    )
    while remaining:
        eligible = [
            station_id
            for station_id in priority
            if quotas[station_id] < point_capacity[station_id]
        ]
        if not eligible:
            raise ValueError("Station capacities cannot satisfy the requested total")
        for station_id in eligible:
            if remaining == 0:
                break
            quotas[station_id] += 1
            remaining -= 1

    selected = []
    for station_id in station_ids:
        station_candidates = station_rows[station_id]
        groups: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
        for row in station_candidates:
            groups[row["_selection_key"]].append(row)

        representatives = []
        for members in groups.values():
            if members[0]["_segment_valid"]:
                segment = members[0]["_segment_coordinates"]
                center = (
                    sum(point[0] for point in segment) / len(segment),
                    sum(point[1] for point in segment) / len(segment),
                )
                representative = min(
                    members,
                    key=lambda row: (
                        _distance_m(
                            row["latitude"],
                            row["longitude"],
                            center[0],
                            center[1],
                        ),
                        _stable_id(row["pillar_point_id"]),
                    ),
                )
            else:
                representative = min(
                    members, key=lambda row: _stable_id(row["pillar_point_id"])
                )
            representatives.append(representative)

        station_latitude = station_candidates[0].get("station_latitude")
        station_longitude = station_candidates[0].get("station_longitude")
        if station_latitude is None or station_longitude is None:
            anchor = (
                sum(row["latitude"] for row in station_candidates)
                / len(station_candidates),
                sum(row["longitude"] for row in station_candidates)
                / len(station_candidates),
            )
        else:
            anchor = (float(station_latitude), float(station_longitude))

        quota = quotas[station_id]
        chosen = _spatial_order(representatives, min(quota, len(representatives)), anchor)
        if len(chosen) < quota:
            chosen_ids = {row["pillar_point_id"] for row in chosen}
            remainder = [
                row
                for row in station_candidates
                if row["pillar_point_id"] not in chosen_ids
            ]
            chosen.extend(_spatial_order(remainder, quota - len(chosen), anchor))

        selected.extend(chosen)

    result = []
    for row in selected:
        point = {
            key: value
            for key, value in row.items()
            if not key.startswith("_") and key != "segment_data"
        }
        point["segment_coordinates"] = [
            [latitude, longitude] for latitude, longitude in row["_segment_coordinates"]
        ]
        point["segment_signature"] = row["_segment_signature"]
        point["segment_valid"] = row["_segment_valid"]
        point["selection_key"] = row["_selection_key"]
        result.append(point)

    if len(result) != target_total or len(
        {row["pillar_point_id"] for row in result}
    ) != target_total:
        raise RuntimeError("Selection did not produce the requested unique point count")

    return result
