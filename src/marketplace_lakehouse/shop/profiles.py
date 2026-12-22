"""How big the simulated marketplace is."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Profile:
    name: str
    sellers: int
    products: int
    offers: int
    customers: int
    orders_per_day: int


PROFILES = {
    profile.name: profile
    for profile in (
        Profile("tiny", 6, 150, 240, 80, 30),
        Profile("small", 40, 8_000, 12_000, 4_000, 400),
        Profile("full", 300, 350_000, 500_000, 200_000, 5_000),
    )
}
