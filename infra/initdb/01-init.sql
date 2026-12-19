-- Инициализация Postgres при первом запуске контейнера.
--
-- У каждого микросервиса своя база: сервисы не делят схемы и не знают друг о друге.
CREATE DATABASE orders;
CREATE DATABASE payments;
