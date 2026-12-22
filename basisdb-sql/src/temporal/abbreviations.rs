//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Postgres 19 default abbreviations, grouped by offset or region. See
//! `src/timezone/tznames/Default` in the upstream source tree. A name backed
//! by a region must be resolved at the instant in question.

pub(super) fn fixed(name: &str) -> Option<i32> {
    Some(match name {
        "HST" | "TAHT" => -36_000,
        "MART" => -34_200,
        "AKST" | "GAMT" => -32_400,
        "AKDT" | "PST" => -28_800,
        "MST" | "PDT" => -25_200,
        "CST" | "GALT" | "MDT" => -21_600,
        "ACT" | "CDT" | "COT" | "EST" | "PET" => -18_000,
        "AMT" | "AST" | "BOT" | "EDT" => -14_400,
        "NFT" | "NST" => -12_600,
        "ADT" | "BRA" | "BRT" | "CLST" | "GFT" | "PMST" | "PYST" | "UYT" | "WGT" => -10_800,
        "NDT" => -9_000,
        "BRST" | "FNT" | "PMDT" | "UYST" | "WGST" => -7_200,
        "AZOT" | "EGT" | "FNST" => -3_600,
        "AZOST" | "EGST" | "GMT" | "UCT" | "UT" | "UTC" | "WET" | "Z" | "ZULU" => 0,
        "BST" | "CET" | "MET" | "MEZ" | "WAT" | "WETDST" => 3_600,
        "BDST" | "CEST" | "CETDST" | "EET" | "IST" | "MEST" | "MESZ" | "METDST" | "SAST" => 7_200,
        "EAT" | "EEST" | "EETDST" | "FET" | "IDT" => 10_800,
        "IRT" => 12_600,
        "MSD" | "MUT" | "RET" | "SCT" => 14_400,
        "AFT" => 16_200,
        "MUST" | "MVT" | "PKT" | "TFT" | "TJT" | "UZT" => 18_000,
        "NPT" => 20_700,
        "ALMT" | "BDT" | "BTT" | "KGST" | "PKST" | "UZST" | "XJT" | "YEKST" => 21_600,
        "MMT" => 23_400,
        "ALMST" | "CXT" | "ICT" | "WAST" => 25_200,
        "AWST" | "BNT" | "BORT" | "CCT" | "HKT" | "MYT" | "PHT" | "WADT" => 28_800,
        "ACWST" => 31_500,
        "AWSST" | "JAYT" | "JST" | "KST" | "PWT" | "ULAST" | "WDT" => 32_400,
        "ACST" | "CAST" => 34_200,
        "AEST" | "CHUT" | "DDUT" | "KDT" | "LIGT" | "MPT" | "PGT" | "TRUT" | "YAPT" => 36_000,
        "ACDT" | "ACSST" | "CADT" | "LHST" | "SADT" => 37_800,
        "AEDT" | "AESST" | "PONT" | "VUT" => 39_600,
        "FJT" | "GILT" | "MHT" | "NZST" | "NZT" | "TVT" | "WAKT" | "WFT" => 43_200,
        "CHAST" => 45_900,
        "FJST" | "NZDT" | "TOT" => 46_800,
        "CHADT" => 49_500,
        _ => return None,
    })
}

pub(super) fn region(name: &str) -> Option<&'static str> {
    Some(match name {
        "ARST" | "ART" => "America/Argentina/Buenos_Aires",
        "PYT" => "America/Asuncion",
        "VET" => "America/Caracas",
        "GYT" => "America/Guyana",
        "CLT" => "America/Santiago",
        "DAVT" => "Antarctica/Davis",
        "MAWT" => "Antarctica/Mawson",
        "ANAST" | "ANAT" => "Asia/Anadyr",
        "TMT" => "Asia/Ashgabat",
        "AZST" | "AZT" => "Asia/Baku",
        "KGT" => "Asia/Bishkek",
        "LKT" => "Asia/Colombo",
        "IRKST" | "IRKT" => "Asia/Irkutsk",
        "PETST" | "PETT" => "Asia/Kamchatka",
        "KRAST" | "KRAT" => "Asia/Krasnoyarsk",
        "MAGST" | "MAGT" => "Asia/Magadan",
        "NOVST" | "NOVT" => "Asia/Novosibirsk",
        "OMSST" | "OMST" => "Asia/Omsk",
        "SGT" => "Asia/Singapore",
        "GEST" | "GET" => "Asia/Tbilisi",
        "ULAT" => "Asia/Ulaanbaatar",
        "VLAST" | "VLAT" => "Asia/Vladivostok",
        "YAKST" | "YAKT" => "Asia/Yakutsk",
        "YEKT" => "Asia/Yekaterinburg",
        "AMST" => "Asia/Yerevan",
        "FKST" | "FKT" => "Atlantic/Stanley",
        "LHDT" => "Australia/Lord_Howe",
        "MSK" => "Europe/Moscow",
        "VOLT" => "Europe/Volgograd",
        "IOT" => "Indian/Chagos",
        "EASST" | "EAST" => "Pacific/Easter",
        "TKT" => "Pacific/Fakaofo",
        "LINT" => "Pacific/Kiritimati",
        "KOST" => "Pacific/Kosrae",
        "NUT" => "Pacific/Niue",
        "CKT" => "Pacific/Rarotonga",
        _ => return None,
    })
}
