"""Germany's four transmission (TSO) zones, with a station-ID prefix and real postal codes in each."""

from typing import Literal

TransmissionZone = Literal["50Hertz", "Amprion", "TenneT", "TransnetBW"]

ZONES: tuple[str, ...] = ("50Hertz", "Amprion", "TenneT", "TransnetBW")

ZONE_PREFIX: dict[str, str] = {"50Hertz": "50H", "Amprion": "AMP", "TenneT": "TEN", "TransnetBW": "TBW"}

# Cities that sit clearly inside one zone.
ZONE_PLZ: dict[str, list[str]] = {
    "50Hertz": ["10115", "20095", "04109", "01067", "09111"],  # Berlin, Hamburg, Leipzig, Dresden, Chemnitz
    "Amprion": ["40213", "50667", "44135", "45127", "66111"],  # Düsseldorf, Köln, Dortmund, Essen, Saarbrücken
    "TenneT": ["80331", "30159", "90402", "28195", "24103"],  # München, Hannover, Nürnberg, Bremen, Kiel
    "TransnetBW": ["70173", "76133", "68159", "79098"],  # Stuttgart, Karlsruhe, Mannheim, Freiburg
}
