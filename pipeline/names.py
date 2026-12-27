"""Understandable English display names for worldwide stations.

Agency feeds publish place names in their own language/script. Latin-
script place names (Schönebeck, Přelouč, Popędzynka) are readable to
an English reader and are kept as-is; generic words and river names
get their English form. Thai script is not readable to the dashboard's
audience, so Thai stations use ThaiWater's own English geocode fields
(subdistrict/district/province) plus a verified river-name mapping,
with the original Thai name kept as a secondary label.
"""
from __future__ import annotations

import re
import unicodedata

THAI_RE = re.compile(r"[\u0e00-\u0e7f]")

# Thai river names (as published by ThaiWater) -> English.
THAI_RIVERS = {
    "แม่น้ำเจ้าพระยา": "Chao Phraya River",
    "แม่น้ำชี": "Chi River",
    "แม่น้ำมูล": "Mun River",
    "แม่น้ำน่าน": "Nan River",
    "แม่น้ำปัตตานี": "Pattani River",
    "แม่น้ำแควน้อย": "Khwae Noi River",
    "แม่น้ำเขาสมิง": "Khao Saming River",
    "แม่น้ำป่าสัก": "Pasak River",
    "แม่น้ำโขง": "Mekong River",
    "แม่น้ำปิง": "Ping River",
    "แม่น้ำวัง": "Wang River",
    "แม่น้ำยม": "Yom River",
    "แม่น้ำท่าจีน": "Tha Chin River",
    "แม่น้ำแม่กลอง": "Mae Klong River",
    "แม่น้ำบางปะกง": "Bang Pakong River",
    "แม่น้ำตาปี": "Tapi River",
    "แม่น้ำปากพนัง": "Pak Phanang River",
    "แม่น้ำตรัง": "Trang River",
    "แม่น้ำโก-ลก": "Kolok River",
    "แม่น้ำสายบุรี": "Sai Buri River",
    "ห้วยหลวง": "Huai Luang",
    "คลองพระสะทึง": "Khlong Phra Sathueng",
    "น้ำแม่ลาว": "Mae Lao River",
    "Pasak": "Pasak River",
}

# Verified English names for the shipped Thai stations, from
# ThaiWater's own English geocode fields (checked live 2026-12-27).
# Used to rename stations already stored by earlier builds.
THAI_STATION_ENGLISH = {
    "th:2677": ("Kgt.10 Sa Khwan, Sa Kaeo", "Khlong Phra Sathueng"),
    "th:2744": ("C.13 Chao Phraya Dam downstream, Chai Nat",
                "Chao Phraya River"),
    "th:2845": ("E.18 Maba, Roi Et", "Chi River"),
    "th:2568": ("Z.10 Thep Nimit, Trat", "Khao Saming River"),
    "th:2572": ("K.10 Lum Sum, Kanchanaburi", "Khwae Noi River"),
    "th:2773": ("M.104 Ban Phae, Buri Ram", "Mun River"),
    "th:3219": ("N.1 Fai Kaeo, Nan", "Nan River"),
    "th:2580": ("G.10 Mae Saruai, Chiang Rai", "Mae Lao River"),
    "th:3076": ("Kh.103 Mu Mon, Udon Thani", "Huai Luang"),
    "th:3291": ("X.36 Yan Yao, Surat Thani", ""),
    "th:1373277": ("HDA011 Khlong Chon Bridge (Ban Sang Sok)",
                   "Pasak River"),
    "th:562799": ("BLGTD01 Bang Lang Dam downstream bridge, "
                  "Bannang Sata, Yala", "Pattani River"),
}

# River names with a standard English form.
RIVER_ENGLISH = {
    "rhein": "Rhine River",
    "donau": "Danube River",
    "wisła": "Vistula River",
    "wisla": "Vistula River",
    "odra": "Oder River",
    "labe": "Elbe River",
    "vltava": "Vltava River",
    "morava": "Morava River",
    "ohře": "Ohře River",
    "berounka": "Berounka River",
    "sázava": "Sázava River",
    "dyje": "Dyje River",
    "lužnice": "Lužnice River",
    "úpa": "Úpa River",
    "orlice": "Orlice River",
    "bečva": "Bečva River",
    "warta": "Warta River",
    "bug": "Bug River",
    "narew": "Narew River",
    "san": "San River",
    "noteć": "Noteć River",
    "biebrza": "Biebrza River",
    "wieprz": "Wieprz River",
    "dunajec": "Dunajec River",
    "pilica": "Pilica River",
    "bóbr": "Bóbr River",
    "elbe": "Elbe River",
    "weser": "Weser River",
    "oder": "Oder River",
    "mosel": "Moselle River",
    "neckar": "Neckar River",
    "main": "Main River",
    "ems": "Ems River",
    "lahn": "Lahn River",
    "saale": "Saale River",
    "havel": "Havel River",
    "kemijoki": "Kemijoki River",
    "tornionjoki": "Tornionjoki River",
    "oulujoki": "Oulujoki River",
    "kymijoki": "Kymijoki River",
    "lapuanjoki": "Lapuanjoki River",
    "torneälven": "Torneälven River",
    "ångermanälven": "Ångermanälven River",
    "umeälven": "Umeälven River",
    "ljungan": "Ljungan River",
    "göta älv": "Göta Älv River",
    "motala ström": "Motala Ström River",
    "rio negro": "Rio Negro",
    "madeira river": "Madeira River",
    "sao francisco river": "São Francisco River",
    "taquari river": "Taquari River",
    "acre river": "Acre River",
    "juruena river": "Juruena River",
}

# Generic descriptor words translated in station/region labels.
_DESCRIPTOR_WORDS = [
    (r"\bStandort\b", "Office"),
    (r"\bSchleuse\b", "Lock"),
    (r"\bWehr\b", "Weir"),
    (r",\s*ylä\b", " (upper)"),
    (r"\bylä\b", "upper"),
    (r"\bHorní\b", "Upper"),
    (r"\bstare\b", "Stare"),
    (r"\bNot specify\b", ""),
    (r"\bChi Basin Basin\b", "Chi Basin"),
]


def has_thai(text: str | None) -> bool:
    return bool(text and THAI_RE.search(text))


def english_river(river: str | None, catchment: str | None = "") -> str:
    """English river label; falls back to the English basin/catchment."""
    river = (river or "").strip()
    if river in THAI_RIVERS:
        return THAI_RIVERS[river]
    if has_thai(river):
        basin = (catchment or "").strip()
        basin = re.sub(r"\s*Basin$", "", basin)
        basin = re.sub(r"\s*Basin$", "", basin)  # "Chi Basin Basin"
        if basin and not has_thai(basin) and basin.lower() != "not specify":
            return f"{basin} River" if not basin.endswith("River") else basin
        return ""
    key = river.lower()
    if key in RIVER_ENGLISH:
        return RIVER_ENGLISH[key]
    if river and river == river.upper() and len(river) > 3:
        river = river.title()
    return river


def english_label(text: str | None) -> str:
    """Translate generic descriptors; keep readable place names."""
    out = (text or "").strip()
    for pattern, repl in _DESCRIPTOR_WORDS:
        out = re.sub(pattern, repl, out)
    out = re.sub(r"\s{2,}", " ", out).strip(" ,")
    # Title-case shouty agency names (SMHI rivers, USGS sites already
    # handled) without touching mixed-case names.
    if out and out == out.upper() and len(out) > 4:
        out = out.title()
    return out


def thai_station_english(station: dict, geocode: dict, basin_en: str,
                         river_thai: str) -> tuple[str, str, str, str]:
    """(name, river, town, region) in English from ThaiWater fields.

    Prefers the source's English station name when present; otherwise
    station code + English subdistrict + province from the geocode.
    """
    name_dict = station.get("tele_station_name") or {}
    code = str(station.get("tele_station_oldcode") or "").strip()
    name_en = ""
    if isinstance(name_dict, dict):
        name_en = str(name_dict.get("en") or "").strip()
    geo = geocode or {}

    def geo_en(field: str) -> str:
        value = geo.get(field) or {}
        return str(value.get("en") or "").strip() if isinstance(value, dict) else ""

    tumbon = geo_en("tumbon_name")
    province = geo_en("province_name")
    if name_en and not has_thai(name_en):
        name = f"{code} {name_en}".strip() if code and code not in name_en else name_en
    else:
        place = ", ".join(x for x in (tumbon, province) if x)
        name = f"{code} {place}".strip() if place else (
            f"{code} Thailand gauge".strip() if code else "Thailand gauge")
    river = english_river(river_thai, basin_en)
    return name, river, tumbon, province


def fold(text: str | None) -> str:
    """Accent-folded lowercase form, for search matching."""
    decomposed = unicodedata.normalize("NFKD", text or "")
    return "".join(c for c in decomposed
                   if not unicodedata.combining(c)).lower()
