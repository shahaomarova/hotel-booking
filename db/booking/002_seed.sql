-- тестовые данные

-- демо-отель
INSERT INTO hotels (name, city, stars, address)
VALUES ('Demo Hotel', 'Almaty', 4, 'Abay Ave 1');

INSERT INTO room_types (hotel_id, name, capacity, price_per_night, total_rooms, amenities)
VALUES (1, 'Demo Room', 2, 25000, 5, '["wifi", "breakfast"]');

-- 40 отелей
INSERT INTO hotels (name, city, stars, address)
SELECT format('%s %s Hotel', c.city, (ARRAY['Grand','Plaza','Park','Royal','Central','Silk Way','Steppe','Nomad','Sky','Garden'])[g]),
       c.city,
       1 + (g % 5),
       format('%s street %s', c.city, g * 7)
FROM (VALUES ('Almaty'), ('Astana'), ('Shymkent'), ('Kyzylorda')) AS c(city),
     generate_series(1, 10) AS g;

INSERT INTO room_types (hotel_id, name, capacity, price_per_night, total_rooms, amenities)
SELECT h.id, t.name, t.capacity,
       t.base_price * h.stars,
       t.rooms + (h.id % 7)::int,
       t.amenities::jsonb
FROM hotels h
CROSS JOIN (VALUES
    ('Standard', 2, 6000, 20, '["wifi"]'),
    ('Deluxe',   3, 9000, 10, '["wifi", "breakfast", "minibar"]'),
    ('Suite',    4, 15000, 4, '["wifi", "breakfast", "minibar", "jacuzzi"]')
) AS t(name, capacity, base_price, rooms, amenities)
WHERE h.id > 1
ORDER BY h.id, t.base_price;

-- инвентарь, 150 дней
INSERT INTO room_inventory (hotel_id, room_type_id, stay_date, total_rooms, reserved_rooms)
SELECT rt.hotel_id, rt.id, d::date, rt.total_rooms, 0
FROM room_types rt
CROSS JOIN generate_series(CURRENT_DATE, CURRENT_DATE + 149, INTERVAL '1 day') AS d;

ANALYZE;
