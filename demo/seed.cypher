// Четыре учебные точки. Координаты задают расположение для геопоиска.
// Идентификаторы demo-* и MERGE позволяют повторять загрузку без дублей.
MERGE (station:Node {id: 'demo-station'})
SET station += {name: 'station', type: 'station', lat: 53.8902, lon: 27.5515}
MERGE (center:Node {id: 'demo-center'})
SET center += {name: 'city center', type: 'junction', lat: 53.9006, lon: 27.5590}
MERGE (airport:Node {id: 'demo-airport'})
SET airport += {name: 'airport', type: 'airport', lat: 53.8898, lon: 28.0325}
MERGE (fuel:Node {id: 'demo-fuel'})
SET fuel += {name: 'Demo Fuel', type: 'gas station', lat: 53.9009, lon: 27.5610}
// Длины дорог заданы вручную в километрах. Маршрут до аэропорта даёт 1.4 + 39.0 км.
// Поиск пути выбирает кратчайшую цепочку по числу рёбер, затем суммирует distance.
MERGE (station)-[first:ROAD {id: 'demo-station-center'}]->(center)
SET first += {distance: 1.4, road_type: 'local', max_speed: 50, gradient: 0.0}
MERGE (center)-[second:ROAD {id: 'demo-center-airport'}]->(airport)
SET second += {distance: 39.0, road_type: 'highway', max_speed: 90, gradient: 0.0}
MERGE (center)-[third:ROAD {id: 'demo-center-fuel'}]->(fuel)
SET third += {distance: 0.2, road_type: 'local', max_speed: 40, gradient: 0.0}
RETURN station.name, center.name, airport.name, fuel.name;
