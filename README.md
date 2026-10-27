# mavlink-device-router-service

سرویس مرکزی است. دستگاه و ایستگاه با mTLS به آن وصل می‌شوند و فقط زوج‌های داخل فایل مجوز `DATA` رد و بدل می‌کنند.

قرارداد پیام روی سیم در پکیج `tunnel` همین ماژول است. Agent همان پکیج را وارد می‌کند و نسخه دوم ندارد.

فرمان‌ها:

```text
go run ./cmd/relay-router --config configs/router.example.yaml --identities configs/identities.example.yaml --grants configs/grants.example.yaml
go run ./cmd/devcert init-ca --out <dir>
```

تست:

```text
go test ./...
```
