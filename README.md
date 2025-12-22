mlops hw2

fraud_detector/models/model.cbm доступна по ссылке https://drive.google.com/drive/folders/1QUBSUNI4sUL9N2Pgb5nN0DmqQo1BXC3J?usp=sharing

поднимаем контейнер

docker-compose up --build

проверяем таблицу

docker-compose exec db psql -U user -d fraud_db -c "\dt"

слушаем логи и переходим в другой терминал для продолжения

docker-compose logs -f kafka

docker-compose logs -f db_writer

python tools/produce_from_csv.py --csv test.csv --bootstrap localhost:9092

docker-compose down
