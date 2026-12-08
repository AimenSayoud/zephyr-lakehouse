"""European NUTS-2 metropolitan benchmark regions for zephyr-lakehouse."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EuRegion:
    city_id: str
    city_name: str
    country_code: str
    country_name: str
    nuts2_code: str
    latitude: float
    longitude: float
    population_k: int


EU_REGIONS: tuple[EuRegion, ...] = (
    EuRegion("amsterdam-nl", "Amsterdam", "NL", "Netherlands", "NL32", 52.3676, 4.9041, 918),
    EuRegion("rotterdam-nl", "Rotterdam", "NL", "Netherlands", "NL33", 51.9244, 4.4777, 664),
    EuRegion("berlin-de", "Berlin", "DE", "Germany", "DE30", 52.5200, 13.4050, 3755),
    EuRegion("munich-de", "Munich", "DE", "Germany", "DE21", 48.1351, 11.5820, 1512),
    EuRegion("poznan-pl", "Poznan", "PL", "Poland", "PL41", 52.4064, 16.9252, 541),
    EuRegion("warsaw-pl", "Warsaw", "PL", "Poland", "PL91", 52.2297, 21.0122, 1861),
    EuRegion("paris-fr", "Paris", "FR", "France", "FR10", 48.8566, 2.3522, 2113),
    EuRegion("lyon-fr", "Lyon", "FR", "France", "FRK2", 45.7640, 4.8357, 522),
    EuRegion("brussels-be", "Brussels", "BE", "Belgium", "BE10", 50.8503, 4.3517, 1241),
    EuRegion("vienna-at", "Vienna", "AT", "Austria", "AT13", 48.2082, 16.3738, 1982),
    EuRegion("zurich-ch", "Zurich", "CH", "Switzerland", "CH04", 47.3769, 8.5417, 427),
    EuRegion("luxembourg-lu", "Luxembourg", "LU", "Luxembourg", "LU00", 49.6116, 6.1319, 132),
)

REGION_BY_ID: dict[str, EuRegion] = {r.city_id: r for r in EU_REGIONS}
