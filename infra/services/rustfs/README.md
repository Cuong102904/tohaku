# RustFS (object storage S3)

Kho object cho lakehouse (Iceberg data và metadata). Chạy trong profile `lake`:
`docker compose --profile lake up -d`. Image `rustfs/rustfs:1.0.4` (digest ghim trong `docker-compose.yml`).

| Mục | Giá trị |
|---|---|
| Endpoint trong mạng compose | `http://rustfs:9000` |
| Cổng host (chỉ `127.0.0.1`) | `TOHAKU_RUSTFS_PORT` = 19000 (S3), `TOHAKU_RUSTFS_CONSOLE_PORT` = 19001 (console) |
| Bucket | `tohaku-lake` (warehouse Iceberg, key-prefix `warehouse`), `tohaku-landing` |
| Volume | `rustfs-data` |
| Region / addressing | `us-east-1`, path-style |

## Secret

`.secrets/rustfs-root` (mode 600, không commit; đổi đường dẫn bằng `TOHAKU_RUSTFS_SECRET_FILE`), hai dòng:

```
access-key=<access key>
secret-key=<secret key>
```

`entrypoint.sh` đọc file này rồi xuất `RUSTFS_ACCESS_KEY`/`RUSTFS_SECRET_KEY`. Cùng file được `rustfs-init`
và `lakekeeper-init` đọc. Trino dùng cặp key này qua `trino-iceberg.properties` (xem `../trino/README.md`);
khi đổi key phải đổi cả hai file.

Container RustFS chạy với `user: "0"` vì file secret mode 600 thuộc user host, còn uid mặc định của image
(10001) không đọc được; chỉ dùng ở local một máy, cổng chỉ bind `127.0.0.1`; môi trường thật: `infra/README.md`, mục "Yêu cầu môi trường thật".

## Tạo bucket

`rustfs-init` (one-shot, image `curlimages/curl`) chạy `init-buckets.sh`: `PUT` từng bucket bằng
`curl --aws-sigv4`, coi 200/409 là thành công nên chạy lại bao nhiêu lần cũng không lỗi.

## Điểm lỗi duy nhất

Một node RustFS, một volume, không replication. Mất volume `rustfs-data` là mất toàn bộ bảng Iceberg
(Kafka giữ 7 ngày nên chỉ dựng lại được phần gần đây). Backup và HA thuộc giai đoạn production.
