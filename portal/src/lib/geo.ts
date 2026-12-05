/**
 * Static 8 divisions & 64 districts lookup generated from geo_codes.json.
 * Canonical HDX COD-AB PCODEs (BD10..BD60 divisions, 6-char BDxxxx districts).
 */

export interface GeoDivisionOption {
  id: string;
  name_en: string;
  name_bn: string;
}

export interface GeoDistrictOption {
  id: string;
  division_id: string;
  name_en: string;
  name_bn: string;
}

export const DIVISIONS: readonly GeoDivisionOption[] = [
  {
    "id": "BD10",
    "name_en": "Barishal",
    "name_bn": "বরিশাল"
  },
  {
    "id": "BD20",
    "name_en": "Chattogram",
    "name_bn": "চট্টগ্রাম"
  },
  {
    "id": "BD30",
    "name_en": "Dhaka",
    "name_bn": "ঢাকা"
  },
  {
    "id": "BD40",
    "name_en": "Khulna",
    "name_bn": "খুলনা"
  },
  {
    "id": "BD45",
    "name_en": "Mymensingh",
    "name_bn": "ময়মনসিংহ"
  },
  {
    "id": "BD50",
    "name_en": "Rajshahi",
    "name_bn": "রাজশাহী"
  },
  {
    "id": "BD55",
    "name_en": "Rangpur",
    "name_bn": "রংপুর"
  },
  {
    "id": "BD60",
    "name_en": "Sylhet",
    "name_bn": "সিলেট"
  }
] as const;

export const DISTRICTS: readonly GeoDistrictOption[] = [
  {
    "id": "BD1004",
    "division_id": "BD10",
    "name_en": "Barguna",
    "name_bn": "বরগুনা"
  },
  {
    "id": "BD1006",
    "division_id": "BD10",
    "name_en": "Barishal",
    "name_bn": "বরিশাল"
  },
  {
    "id": "BD1009",
    "division_id": "BD10",
    "name_en": "Bhola",
    "name_bn": "ভোলা"
  },
  {
    "id": "BD1042",
    "division_id": "BD10",
    "name_en": "Jhalokati",
    "name_bn": "ঝালকাঠি"
  },
  {
    "id": "BD1078",
    "division_id": "BD10",
    "name_en": "Patuakhali",
    "name_bn": "পটুয়াখালী"
  },
  {
    "id": "BD1079",
    "division_id": "BD10",
    "name_en": "Pirojpur",
    "name_bn": "পিরোজপুর"
  },
  {
    "id": "BD2003",
    "division_id": "BD20",
    "name_en": "Bandarban",
    "name_bn": "বান্দরবান"
  },
  {
    "id": "BD2012",
    "division_id": "BD20",
    "name_en": "Brahmanbaria",
    "name_bn": "ব্রাহ্মণবাড়িয়া"
  },
  {
    "id": "BD2013",
    "division_id": "BD20",
    "name_en": "Chandpur",
    "name_bn": "চাঁদপুর"
  },
  {
    "id": "BD2015",
    "division_id": "BD20",
    "name_en": "Chattogram",
    "name_bn": "চট্টগ্রাম"
  },
  {
    "id": "BD2019",
    "division_id": "BD20",
    "name_en": "Cumilla",
    "name_bn": "কুমিল্লা"
  },
  {
    "id": "BD2022",
    "division_id": "BD20",
    "name_en": "Cox's Bazar",
    "name_bn": "কক্সবাজার"
  },
  {
    "id": "BD2030",
    "division_id": "BD20",
    "name_en": "Feni",
    "name_bn": "ফেনী"
  },
  {
    "id": "BD2046",
    "division_id": "BD20",
    "name_en": "Khagrachhari",
    "name_bn": "খাগড়াছড়ি"
  },
  {
    "id": "BD2051",
    "division_id": "BD20",
    "name_en": "Lakshmipur",
    "name_bn": "লক্ষ্মীপুর"
  },
  {
    "id": "BD2075",
    "division_id": "BD20",
    "name_en": "Noakhali",
    "name_bn": "নোয়াখালী"
  },
  {
    "id": "BD2084",
    "division_id": "BD20",
    "name_en": "Rangamati",
    "name_bn": "রাঙ্গামাটি"
  },
  {
    "id": "BD3026",
    "division_id": "BD30",
    "name_en": "Dhaka",
    "name_bn": "ঢাকা"
  },
  {
    "id": "BD3029",
    "division_id": "BD30",
    "name_en": "Faridpur",
    "name_bn": "ফরিদপুর"
  },
  {
    "id": "BD3033",
    "division_id": "BD30",
    "name_en": "Gazipur",
    "name_bn": "গাজীপুর"
  },
  {
    "id": "BD3035",
    "division_id": "BD30",
    "name_en": "Gopalganj",
    "name_bn": "গোপালগঞ্জ"
  },
  {
    "id": "BD3048",
    "division_id": "BD30",
    "name_en": "Kishoreganj",
    "name_bn": "কিশোরগঞ্জ"
  },
  {
    "id": "BD3054",
    "division_id": "BD30",
    "name_en": "Madaripur",
    "name_bn": "মাদারীপুর"
  },
  {
    "id": "BD3056",
    "division_id": "BD30",
    "name_en": "Manikganj",
    "name_bn": "মানিকগঞ্জ"
  },
  {
    "id": "BD3059",
    "division_id": "BD30",
    "name_en": "Munshiganj",
    "name_bn": "মুন্সিগঞ্জ"
  },
  {
    "id": "BD3067",
    "division_id": "BD30",
    "name_en": "Narayanganj",
    "name_bn": "নারায়ণগঞ্জ"
  },
  {
    "id": "BD3068",
    "division_id": "BD30",
    "name_en": "Narsingdi",
    "name_bn": "নরসিংদী"
  },
  {
    "id": "BD3082",
    "division_id": "BD30",
    "name_en": "Rajbari",
    "name_bn": "রাজবাড়ী"
  },
  {
    "id": "BD3086",
    "division_id": "BD30",
    "name_en": "Shariatpur",
    "name_bn": "শরীয়তপুর"
  },
  {
    "id": "BD3093",
    "division_id": "BD30",
    "name_en": "Tangail",
    "name_bn": "টাঙ্গাইল"
  },
  {
    "id": "BD4001",
    "division_id": "BD40",
    "name_en": "Bagerhat",
    "name_bn": "বাগেরহাট"
  },
  {
    "id": "BD4018",
    "division_id": "BD40",
    "name_en": "Chuadanga",
    "name_bn": "চুয়াডাঙ্গা"
  },
  {
    "id": "BD4041",
    "division_id": "BD40",
    "name_en": "Jashore",
    "name_bn": "যশোর"
  },
  {
    "id": "BD4044",
    "division_id": "BD40",
    "name_en": "Jhenaidah",
    "name_bn": "ঝিনাইদহ"
  },
  {
    "id": "BD4047",
    "division_id": "BD40",
    "name_en": "Khulna",
    "name_bn": "খুলনা"
  },
  {
    "id": "BD4050",
    "division_id": "BD40",
    "name_en": "Kushtia",
    "name_bn": "কুষ্টিয়া"
  },
  {
    "id": "BD4055",
    "division_id": "BD40",
    "name_en": "Magura",
    "name_bn": "মাগুরা"
  },
  {
    "id": "BD4057",
    "division_id": "BD40",
    "name_en": "Meherpur",
    "name_bn": "মেহেরপুর"
  },
  {
    "id": "BD4065",
    "division_id": "BD40",
    "name_en": "Narail",
    "name_bn": "নড়াইল"
  },
  {
    "id": "BD4087",
    "division_id": "BD40",
    "name_en": "Satkhira",
    "name_bn": "সাতক্ষীরা"
  },
  {
    "id": "BD4539",
    "division_id": "BD45",
    "name_en": "Jamalpur",
    "name_bn": "জামালপুর"
  },
  {
    "id": "BD4561",
    "division_id": "BD45",
    "name_en": "Mymensingh",
    "name_bn": "ময়মনসিংহ"
  },
  {
    "id": "BD4572",
    "division_id": "BD45",
    "name_en": "Netrakona",
    "name_bn": "নেত্রকোণা"
  },
  {
    "id": "BD4589",
    "division_id": "BD45",
    "name_en": "Sherpur",
    "name_bn": "শেরপুর"
  },
  {
    "id": "BD5010",
    "division_id": "BD50",
    "name_en": "Bogura",
    "name_bn": "বগুড়া"
  },
  {
    "id": "BD5038",
    "division_id": "BD50",
    "name_en": "Joypurhat",
    "name_bn": "জয়পুরহাট"
  },
  {
    "id": "BD5064",
    "division_id": "BD50",
    "name_en": "Naogaon",
    "name_bn": "নওগাঁ"
  },
  {
    "id": "BD5069",
    "division_id": "BD50",
    "name_en": "Natore",
    "name_bn": "নাটোর"
  },
  {
    "id": "BD5070",
    "division_id": "BD50",
    "name_en": "Chapainababganj",
    "name_bn": "চাঁপাইনবাবগঞ্জ"
  },
  {
    "id": "BD5076",
    "division_id": "BD50",
    "name_en": "Pabna",
    "name_bn": "পাবনা"
  },
  {
    "id": "BD5081",
    "division_id": "BD50",
    "name_en": "Rajshahi",
    "name_bn": "রাজশাহী"
  },
  {
    "id": "BD5088",
    "division_id": "BD50",
    "name_en": "Sirajganj",
    "name_bn": "সিরাজগঞ্জ"
  },
  {
    "id": "BD5527",
    "division_id": "BD55",
    "name_en": "Dinajpur",
    "name_bn": "দিনাজপুর"
  },
  {
    "id": "BD5532",
    "division_id": "BD55",
    "name_en": "Gaibandha",
    "name_bn": "গাইবান্ধা"
  },
  {
    "id": "BD5549",
    "division_id": "BD55",
    "name_en": "Kurigram",
    "name_bn": "কুড়িগ্রাম"
  },
  {
    "id": "BD5552",
    "division_id": "BD55",
    "name_en": "Lalmonirhat",
    "name_bn": "লালমনিরহাট"
  },
  {
    "id": "BD5573",
    "division_id": "BD55",
    "name_en": "Nilphamari",
    "name_bn": "নীলফামারী"
  },
  {
    "id": "BD5577",
    "division_id": "BD55",
    "name_en": "Panchagarh",
    "name_bn": "পঞ্চগড়"
  },
  {
    "id": "BD5585",
    "division_id": "BD55",
    "name_en": "Rangpur",
    "name_bn": "রংপুর"
  },
  {
    "id": "BD5594",
    "division_id": "BD55",
    "name_en": "Thakurgaon",
    "name_bn": "ঠাকুরগাঁও"
  },
  {
    "id": "BD6036",
    "division_id": "BD60",
    "name_en": "Habiganj",
    "name_bn": "হবিগঞ্জ"
  },
  {
    "id": "BD6058",
    "division_id": "BD60",
    "name_en": "Moulvibazar",
    "name_bn": "মৌলভীবাজার"
  },
  {
    "id": "BD6090",
    "division_id": "BD60",
    "name_en": "Sunamganj",
    "name_bn": "সুনামগঞ্জ"
  },
  {
    "id": "BD6091",
    "division_id": "BD60",
    "name_en": "Sylhet",
    "name_bn": "সিলেট"
  }
] as const;

export function getDivisionById(id: string | null | undefined): GeoDivisionOption | undefined {
  if (!id) return undefined;
  return DIVISIONS.find((d) => d.id === id);
}

export function getDistrictById(id: string | null | undefined): GeoDistrictOption | undefined {
  if (!id) return undefined;
  return DISTRICTS.find((d) => d.id === id);
}

export function getDistrictsByDivision(divisionId?: string | null): GeoDistrictOption[] {
  const list = divisionId
    ? DISTRICTS.filter((d) => d.division_id === divisionId)
    : [...DISTRICTS];
  return [...list].sort((a, b) => a.name_en.localeCompare(b.name_en));
}
