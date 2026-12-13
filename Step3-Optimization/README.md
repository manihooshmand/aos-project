# بهینه‌سازی DeathStarBench — پکیج اجرای محلی

دو آزمایش بهینه‌سازی روی یک ماشین لینوکس با Docker. استک دقیقاً مثل پروژهٔ اصلی:
**C++ microservice + Redis + MongoDB + Nginx** (بدون Python/PostgreSQL در مسیر داده).

## پیش‌نیازها

- لینوکس + Docker Engine و `docker compose` v2
- **۲ هسته CPU، نهایتاً ۴ گیگ RAM** (پکیج برای همین تنظیم شده)
- دسترسی به اینترنت برای pull ایمیج‌ها

```bash
docker --version          # Docker 24+
docker compose version    # v2 plugin
free -h                   # حداقل 3.5GB available
nproc                     # حداقل 2
```

---

## اجرا — ۳ دستور

```bash
cd optimization

# ۱) build ایمیج‌ها (یک‌بار، حدود ۳-۵ دقیقه)
./run.sh build

# ۲) آزمایش ۱ — کش vs دیتابیس (۵ سناریو، حدود ۶ دقیقه)
./run.sh cache

# ۳) آزمایش ۲ — توزیع Nginx (۵ سناریو، حدود ۶ دقیقه)
./run.sh nginx
```

یا همه با هم: `./run.sh all`

---

## آزمایش‌ها (با توضیح کامل)

### آزمایش ۱ — کش vs دیتابیس: کدام لایه را scale کنیم؟

**سرویس C++ (`post`)** یک HTTP server ساده است که درخواست `GET /get?id=N` را این‌طور
پاسخ می‌دهد (دقیقاً مثل compose-post در DeathStarBench):

```
client → post service ─→ Redis[id % n]  GET
                              │ miss
                              ↓
                          MongoDB[id % n]  find
                              │
                              ↓
                          Redis[id % n]  SETEX (ttl 60s)
                              │
                              ↓
                          return body  +  X-Cache: HIT/MISS
```

شاردینگ با `id % n`: هر کانتینر Redis/Mongo فقط یک n-ام از کلیدها را نگه می‌دارد.
این یعنی وقتی تعداد کانتینرها را زیاد می‌کنیم، هر کانتینر مجموعهٔ دادهٔ کوچک‌تری دارد
(RAM کمتر، cache گرم‌تر) ولی load بینشان پخش می‌شود.

**۵ سناریو**:

| سناریو | Redis | MongoDB | چه چیزی را می‌سنجد |
|---|---|---|---|
| **A1** | 1 | 1 | **baseline** — همه‌چیز روی یک کانتینر |
| **A2** | 2 | 1 | cache را ۲ برابر کنیم → آیا تأخیر کمتر می‌شود؟ |
| **A3** | 3 | 1 | cache را ۳ برابر کنیم → تأثیر بیشتر یا نه؟ |
| **A4** | 1 | 2 | دیتابیس را ۲ برابر کنیم → آیا فایده دارد وقتی cache hit بالاست؟ |
| **A5** | 2 | 2 | هر دو لایه را scale کنیم → بهترین یا اتلاف؟ |

**فرضیهٔ قابل آزمایش**: چون cache hit ratio بالاست (~۸۵٪)، scale کردن Redis باید
تأثیر بیشتری روی تأخیر بگذارد تا scale کردن MongoDB (که فقط ۱۵٪ درخواست‌ها به آن
می‌رسند). اگر A2 از A4 بهتر شد، فرضیه تأیید می‌شود.

**بار**: ۶۴ همزمان، ۳۰ ثانیه، working set ۵۰ هزار پست.

---

### آزمایش ۲ — توزیع Nginx: چگونه CPU را بین کانتینرها پخش کنیم؟

**Nginx** (reverse proxy) در جلوی یک **echo backend** C++ قرار دارد. تعداد کانتینر
Nginx را تغییر می‌دهیم ولی **مجموع CPU ثابت نگه می‌داریم (۱.۵ هسته)** تا فقط تأثیر
«نحوهٔ توزیع» مشخص شود، نه تأثیر «بودجهٔ بیشتر».

**۵ سناریو** (همه با مجموع ۱.۵ هسته):

| سناریو | کانتینر Nginx | CPU هر کدام | چه چیزی را می‌سنجد |
|---|---|---|---|
| **B1** | 1 | 1.50 | **baseline** — یک کانتینر، کل بودجه |
| **B2** | 2 | 0.75 | بودجه را نصف کنیم → آیا همزمانی کمک می‌کند؟ |
| **B3** | 3 | 0.50 | بیشتر پخش کنیم |
| **B4** | 4 | 0.375 | ریزترین split |
| **B5** | 2 | 0.75 (pinned) | مثل B2 ولی با cpuset pinning به هسته‌های ۰-۱ |

**فرضیهٔ قابل آزمایش**: توزیع روی چند کانتینر تا حدی کمک می‌کند (همزمانی،
connection handling) ولی اضافه‌کردن بیش از حد (B4) ممکن است overhead context-switch
بیاورد و تأخیر را بالا ببرد. pinning (B5) نسبت به B2 باید cache locality بهتری بدهد.

**بار**: ۹۶ همزمان، ۳۰ ثانیه.

---

## خروجی

پس از اجرا، در پوشهٔ `results/` برای هر سناریو دو فایل CSV:

**`A1.csv`** (خلاصهٔ loadgen):
```
scenario, requests, errors, p50_ms, p95_ms, p99_ms, mean_ms, max_ms, throughput_rps, duration_s
```

**`A1_stats.csv`** (نمونه‌برداری منابع هر ۵ ثانیه):
```
window_id, scenario, service, container, metric, value
```
- هر کانتینر: `cpu_percent`, `mem_mib`
- Redis: `keyspace_hits`, `keyspace_misses`, `evicted_keys`, `used_memory_mib`
- MongoDB: `cache_mib`, `pages_requested`

برای هر ۱۰ سناریو: `A1.csv`, `A1_stats.csv`, `A2.csv`, ... تا `B5_stats.csv` (۲۰ فایل).

---

## پس از اجرا

```bash
cd optimization
zip -r results.zip results/
```

فایل `results.zip` را برگردانید تا نوتبوک تحلیل + ریپورت HTML از روی نتایج ساخته شود.

---

## عیب‌یابی

- **`cpuset` در B5 کار نکرد**: بعضی نسخه‌های `docker compose` از `cpuset:` پشتیبانی
  نمی‌کنند. در این صورت B5 مثل B2 اجرا می‌شود — در نتایج مشخص است.
- **RAM کم است**: پکیج برای ۴GB تنظیم شده (mongo cache 0.25GB، mem_limit 512m).
  اگر باز هم کم است، `CONCURRENCY` را در `docker-compose.yml` به ۳۲ کاهش دهید.
- **mongo کند pull می‌شود**: اولین بار mongo:6 حدود ۳۰۰MB است — یک‌بار، مشکلی نیست.
- **پورت‌ها اشغال**: loadgen داخل شبکهٔ compose است، پورت بیرونی باز نمی‌شود.
- **از اول شروع کنید**: `./run.sh clean`
- **فقط یک سناریو**:
  ```bash
  REDIS_HOSTS=redis1,redis2 MONGO_HOSTS=mongo1 SCENARIO=A2 \
    docker compose -f docker-compose.yml --profile redis2 --profile bench up
  ```

---

## ساختار پوشه

```
optimization/
├── README.md                  (این فایل)
├── run.sh                     (orchestrator — ۳ دستور بالا)
├── docker-compose.yml         (آزمایش ۱: post + redis×3 + mongo×3)
├── docker-compose.nginx.yml   (آزمایش ۲: nginx + echo)
├── service/
│   ├── service.cpp            (C++ HTTP server ساده: post + echo)
│   └── Dockerfile             (ubuntu + hiredis + mongoc, g++ -O2)
├── nginx/
│   ├── nginx.conf             (reverse proxy → echo:8080, keepalive)
│   └── Dockerfile
├── loadgen/
│   ├── loadgen.py             (Python loadgen، ضبط p50/p95/p99)
│   └── Dockerfile
├── seed/
│   └── seed.py                (populate MongoDB با ۵۰K پست + ایندکس)
├── scripts/
│   └── collect_stats.py       (docker stats + redis INFO + mongo status → CSV)
├── scenarios/nginx/
│   └── B1..B5.yml             (override: cpus/cpuset/scale)
└── results/                   (خروجی CSV — بعد از اجرا پر می‌شود)
```

## تنظیمات منابع (۲ هسته / ۴ گیگ)

- mongo: `wiredTigerCacheSizeGB=0.25`, `mem_limit=512m`
- redis: `mem_limit=256m`, no persistence (in-memory فقط)
- post/echo: `THREADS=8`, `mem_limit=256m`
- loadgen: `CONCURRENCY=64` (آزمایش ۱) / `96` (آزمایش ۲), `DURATION=30s`
- nginx: مجموع `cpus=1.5` (echo بقیه را می‌گیرد)

اگه ماشین قوی‌تری دارید، می‌توانید این عددها را در فایل‌های compose بالا ببرید.
