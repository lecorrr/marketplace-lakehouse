"""Names and numbers the simulated shop is made of. Every company, brand and person is invented."""

CATEGORIES = (
    "Смартфони",
    "Ноутбуки",
    "Телевізори",
    "Велика побутова техніка",
    "Дрібна кухонна техніка",
    "Аудіо",
    "Розумний дім",
    "Аксесуари",
)
# In the same order: what the shop sells of each, a typical price in hryvnias, the commission.
CATEGORY_SHARES = (0.10, 0.06, 0.06, 0.08, 0.17, 0.14, 0.12, 0.27)
TYPICAL_PRICES = (14_000, 28_000, 17_000, 16_000, 2_200, 1_900, 1_300, 450)
COMMISSION_PERCENTS = ("5.00", "5.00", "6.00", "7.00", "10.00", "12.00", "12.00", "15.00")

NOUNS = (
    "Смартфон",
    "Ноутбук",
    "Телевізор",
    "Холодильник",
    "Блендер",
    "Навушники",
    "Розумна лампа",
    "Чохол",
)
BRANDS = ("Velkoro", "Astrelo", "Nordavik", "Tivexa", "Orlanto", "Savrona", "Lumeqo", "Brenvik")

SELLER_FIRST = ("Зоряна", "Срібна", "Північна", "Вільна", "Ясна", "Нова", "Степова", "Гірська")
SELLER_SECOND = ("Крамниця", "Техніка", "Оселя", "Мережа", "Комора", "Лавка", "Майстерня", "Точка")

CITIES = (
    "Київ",
    "Дніпро",
    "Львів",
    "Одеса",
    "Харків",
    "Вінниця",
    "Полтава",
    "Черкаси",
    "Луцьк",
    "Чернівці",
)
CITY_SHARES = (0.27, 0.16, 0.13, 0.12, 0.10, 0.06, 0.05, 0.04, 0.04, 0.03)

FIRST_NAMES = ("Олена", "Андрій", "Ірина", "Максим", "Наталія", "Дмитро", "Юлія", "Богдан")
LAST_NAMES = ("Коваль", "Шевчук", "Мельник", "Бондар", "Ткач", "Гончар", "Кравець", "Швець")

SEARCHES = (
    "смартфон",
    "ноутбук для навчання",
    "телевізор 55",
    "холодильник",
    "блендер",
    "бездротові навушники",
    "розумна лампа",
    "чохол",
    "зарядка type-c",
    "подарунок до 1000 грн",
)
# In the order of the devices: desktop, mobile web, Android, iOS.
USER_AGENTS = (
    "Mozilla/5.0 (X11; Linux x86_64; rv:146.0) Gecko/20100101 Firefox/146.0",
    "Mozilla/5.0 (Android 16; Mobile; rv:146.0) Gecko/146.0 Firefox/146.0",
    "marketplace-android/4.12.0",
    "marketplace-ios/4.11.2",
)

SELLER_STATUSES = ("active", "suspended")
OFFER_STATUSES = ("active", "paused", "removed")
PAYMENT_METHODS = ("card", "cash_on_delivery", "installments")
DELIVERY_METHODS = ("branch", "locker", "courier")
CARRIERS = ("Лелека", "Сокіл", "Чумак")
RETURN_REASONS = ("changed_mind", "defect", "wrong_item", "damaged_in_delivery")
