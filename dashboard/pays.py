"""Code pays ISO 3166-1 alpha-2 (colonne country du data lake) -> code numérique ISO 3166-1, qui est
l'identifiant des pays dans le fond de carte dashboard/world-110m.json.

Fond de carte : world-atlas 2.0.2 (countries-110m.json), données Natural Earth, domaine public.
Versionné dans le dépôt pour que la démo fonctionne sans internet. À cette résolution (1:110 M),
les très petits pays (Bahreïn, Singapour, Hong Kong...) n'ont pas de forme : ils restent dans
les graphiques et les tableaux, mais pas sur la carte.

Couvre les 125 pays de l'archive.
"""
ISO_NUM = {
    "AE": "784", "AL": "008", "AM": "051", "AO": "024", "AR": "032", "AT": "040", "AU": "036",
    "AZ": "031", "BA": "070", "BD": "050", "BE": "056", "BF": "854", "BG": "100", "BH": "048",
    "BJ": "204", "BO": "068", "BR": "076", "BY": "112", "CA": "124", "CD": "180", "CH": "756",
    "CI": "384", "CL": "152", "CM": "120", "CO": "170", "CR": "188", "CU": "192", "CY": "196",
    "CZ": "203", "DE": "276", "DK": "208", "DO": "214", "DZ": "012", "EC": "218", "EE": "233",
    "EG": "818", "ES": "724", "ET": "231", "FI": "246", "FR": "250", "GB": "826", "GE": "268",
    "GH": "288", "GR": "300", "GT": "320", "HK": "344", "HN": "340", "HR": "191", "HT": "332",
    "HU": "348", "ID": "360", "IE": "372", "IL": "376", "IN": "356", "IQ": "368", "IR": "364",
    "IT": "380", "JM": "388", "JO": "400", "JP": "392", "KE": "404", "KG": "417", "KH": "116",
    "KR": "410", "KW": "414", "KZ": "398", "LB": "422", "LK": "144", "LT": "440", "LV": "428",
    "LY": "434", "MA": "504", "MD": "498", "MK": "807", "ML": "466", "MM": "104", "MX": "484",
    "MY": "458", "MZ": "508", "NG": "566", "NI": "558", "NL": "528", "NO": "578", "NP": "524",
    "NZ": "554", "OM": "512", "PA": "591", "PE": "604", "PH": "608", "PK": "586", "PL": "616",
    "PR": "630", "PS": "275", "PT": "620", "PY": "600", "QA": "634", "RO": "642", "RS": "688",
    "RU": "643", "SA": "682", "SE": "752", "SG": "702", "SI": "705", "SK": "703", "SN": "686",
    "SV": "222", "SY": "760", "TH": "764", "TM": "795", "TN": "788", "TR": "792", "TT": "780",
    "TW": "158", "TZ": "834", "UA": "804", "UG": "800", "US": "840", "UY": "858", "UZ": "860",
    "VE": "862", "VN": "704", "YE": "887", "ZA": "710", "ZM": "894", "ZW": "716",
}
