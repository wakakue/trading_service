-- У каждого сервиса своя база (так принято в микросервисах).
-- Выполняется один раз при первом старте контейнера postgres.
CREATE DATABASE order_db;
CREATE DATABASE matching_db;
