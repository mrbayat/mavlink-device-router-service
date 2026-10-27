# mavlink-device-router-service

سرویس مرکزی است. دستگاه و ایستگاه با mTLS به آن وصل می‌شوند. سیاست اعمال‌شده از PostgreSQL خوانده می‌شود و فقط زوج‌های همان سیاست `DATA` رد و بدل می‌کنند.

قرارداد پیام روی سیم در پکیج `tunnel` همین ماژول است. Agent همان پکیج را وارد می‌کند و نسخه دوم ندارد.

فرمان‌ها:

```text
go run ./cmd/relay-router
go run ./cmd/migrate -cmd up
go run ./cmd/devcert init-ca --out <dir>
```

تست:

```text
go test ./...
```
