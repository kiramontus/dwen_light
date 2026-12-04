[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-336791)](https://www.postgresql.org/)
[![Version](https://img.shields.io/badge/версия-0.7-orange)](https://github.com/kiramontus/dwen_light)
[![License](https://img.shields.io/badge/лицензия-PostgreSQL-green)](LICENSE)
&emsp;&emsp;[English](README.md) | **Русский**

# DataWarehouse Engine Light version
Расширение PostgreSQL для запуска SQL, PL/pgSQL задач в фоновых процессах

> [!WARNING]
> **Early Preview / Unstable:** Приложение находится в стадии разработки. Возможны ошибки, потеря данных и резкие изменения архитектуры и структуры объектов БД. Не рекомендуется для использования в продуктивных средах.

## Для чего это расширение
Это расширение позволяет выполянть задачи по расчету/загрузке данных на базе PostgreSQL без установки дополнительныъ сервисов.

Управление потоком задач выполняется через таблицу, в которую достаточно вставить строку, чтобы запустить код SQL или PL/pgSQL в фоновом режиме.

## Концепция



Расширение запускает несколько поВыполнение задач распределяется между 