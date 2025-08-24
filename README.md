<<<<<<< HEAD
# 🚀 WB Orders Demo  
**Go + Kafka + Postgres + Cache + Web UI**

Демонстрационный сервис, который:
- читает заказы из **Kafka**
- сохраняет их в **PostgreSQL**
- кэширует в памяти для ускоренного доступа
- выдаёт данные через **HTTP API** и простой **веб‑интерфейс**

---

## 📦 Технологический стек
- **Go (net/http)** — сервер и бизнес‑логика  
- **Apache Kafka (Confluent)** — брокер сообщений  
- **PostgreSQL** — хранение заказов (JSONB‑колонки)  
- **In‑memory cache (map + mutex)**  
- **HTML/JS** — фронтенд  

---

## ✨ Возможности
- 🔄 Онлайн‑обработка сообщений из Kafka (consumer в отдельной горутине)  
- 💾 Сохранение заказов в PostgreSQL  
- ⚡ Быстрый повторный доступ за счёт in‑memory кэша  
- ♻️ Восстановление кеша из БД при старте  
- 🌐 HTTP API: `GET /order/{order_uid}`  
- 💻 Веб‑интерфейс: [`web/index.html`](./web/index.html)  

