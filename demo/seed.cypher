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

// Additional routes branch off the original demo and keep its airport route intact.
UNWIND [
  {id: 'demo-museum', name: 'history museum', type: 'museum', lat: 53.9200, lon: 27.5980},
  {id: 'demo-riverside-park', name: 'riverside park', type: 'park', lat: 53.9320, lon: 27.6500},
  {id: 'demo-university', name: 'university', type: 'university', lat: 53.9320, lon: 27.5600},
  {id: 'demo-cargo-terminal', name: 'cargo terminal', type: 'terminal', lat: 53.9250, lon: 27.9550}
] AS point
MERGE (node:Node {id: point.id})
SET node += point;

UNWIND [
  {id: 'demo-station-museum', from: 'demo-station', to: 'demo-museum', distance: 6.0, road_type: 'local', max_speed: 50},
  {id: 'demo-museum-park', from: 'demo-museum', to: 'demo-riverside-park', distance: 4.2, road_type: 'local', max_speed: 40},
  {id: 'demo-park-university', from: 'demo-riverside-park', to: 'demo-university', distance: 7.0, road_type: 'local', max_speed: 50},
  {id: 'demo-university-center', from: 'demo-university', to: 'demo-center', distance: 4.6, road_type: 'local', max_speed: 50},
  {id: 'demo-park-terminal', from: 'demo-riverside-park', to: 'demo-cargo-terminal', distance: 26.0, road_type: 'highway', max_speed: 90},
  {id: 'demo-terminal-airport', from: 'demo-cargo-terminal', to: 'demo-airport', distance: 8.0, road_type: 'local', max_speed: 60}
] AS link
MATCH (source:Node {id: link.from}), (destination:Node {id: link.to})
MERGE (source)-[road:ROAD {id: link.id}]->(destination)
SET road += {distance: link.distance, road_type: link.road_type, max_speed: link.max_speed, gradient: 0.0}
RETURN count(road) AS additional_roads;
