# Práctica CQRS — Sistema de Órdenes

Esta es la práctica de la sesión de CQRS. Trabajan en equipo sobre un servicio de órdenes y lo llevan de un CRUD tradicional a CQRS. Duración: 75–90 minutos.

**Stack:** Java 17 · Spring Boot 3 (WebFlux, `Mono`/`Flux`) · Lombok · MapStruct · Maven · arquitectura hexagonal.
No necesitan Docker, Redis, base de datos ni broker. Los adapters de salida simulan Redis con mapas en memoria.

> La guía completa paso a paso está en [`workshop-ordenes/Workshop.md`](workshop-ordenes/Workshop.md). Este README es el resumen. **Lean el Workshop.md antes de empezar.**

---

## 1. Contexto: qué vimos en la exposición

**CQRS** (Command Query Responsibility Segregation) separa dos responsabilidades que en un CRUD viven mezcladas:

| | Command | Query |
|---|---|---|
| Propósito | Cambiar el estado (crear, pagar, cancelar) | Leer datos |
| Modelo | **Write Model** (`Order`) | **Read Model** (`OrderSummary`, `CustomerStats`) |
| Devuelve | Solo un id o un resultado | Datos ya listos para mostrar |
| Reglas de negocio | Sí (validaciones, transiciones de estado) | No |

Piezas que construirán:

- **Outbox:** cada command guarda su cambio y publica un evento (`ORDER_CREATED`, `ORDER_PAID`, `ORDER_CANCELLED`) en una tabla de salida.
- **Projector:** lee los eventos de la outbox y actualiza el Read Model.
- **Consistencia eventual:** entre el command y el momento en que el Read Model se actualiza, la query aún no ve el cambio. Lo van a reproducir y observar.
- **Idempotencia:** un mismo evento puede llegar dos veces y no debe contarse dos veces.
- **Dead Letter Queue (DLQ):** los eventos que fallan se guardan aparte en vez de perderse.
- **Reconciliación:** detectar órdenes que existen en el Write Model pero no en el Read Model.

El flujo completo es:

```
Command → Write Model → Outbox → Projector → Read Model → Query
```

---

## 2. Qué deben hacer

El proyecto ya trae dominio, puertos, controllers y adapters armados. **Solo se editan 4 clases** en `application/service`. Cada una tiene un comentario de cabecera con las reglas y un `TODO Paso N` con pistas.

| Paso | Clase | Test | Qué hacer |
|---|---|---|---|
| 1 | — | — | Leer el modelo y los puertos, y responder las preguntas del equipo (sin código) |
| 2 | `OrderCommandServiceImpl` | `Paso2CommandsTest` | `createOrder`, `payOrder`, `cancelOrder`: validar → cambiar Write Model → publicar evento |
| 3 | `OrderQueryServiceImpl` | `Paso3QueriesTest` | Cuatro queries de una línea, cada una contra el modelo correcto |
| 4 | `OrderSummaryAssembler` | `Paso4SummaryAssemblerTest` | Convertir `Order` en `OrderSummary` desnormalizado (nombres, subtotales, total) |
| 5 | `OrderProjectionServiceImpl` | `Paso5ProjectionTest` | El projector: outbox → Read Model (el corazón del ejercicio) |
| 6 | — | `Paso6ConsistencyTest` | Apagar el projector y observar `201` seguido de `404` |
| 7 | `OrderProjectionServiceImpl` | `Paso7IdempotenceTest` | Ignorar eventos ya procesados |
| 8 | `OrderProjectionServiceImpl` | `Paso8DeadLetterAndReconcileTest` | DLQ y reporte de reconciliación |
| 9 (bonus) | un adapter nuevo | — | Cambiar un adapter de salida sin tocar `application/` ni `domain/` |
| 10 (bonus) | adapter REST | — | Mitigar la consistencia eventual (por ejemplo `202` en vez de `404`) |

**Meta final:** `./mvnw test` con los **29 tests en verde**, incluido `HexagonalArchitectureTest`.

---

## 3. Cómo empezar

**Elijan la rama según su versión de Java** (`java -version`):

| Su Java | Rama | Clonar |
|---|---|---|
| 17 o 21 | `main` | `git clone <url-de-su-fork>` |
| 25 | `java-25` | `git clone -b java-25 <url-de-su-fork>` |

1. Instalen JDK 17 o superior.
2. En el IDE activen el **procesamiento de anotaciones** y el plugin de **Lombok**. Sin eso verán errores falsos.
   En IntelliJ: *Settings → Build → Compiler → Annotation Processors → Enable*.
3. Abran la carpeta `workshop-ordenes` como proyecto Maven.
4. Corran los tests:
   ```bash
   ./mvnw test          # Windows: mvnw.cmd test
   ```
   **Casi todo saldrá en rojo, y es lo esperado.** Cada test es la especificación de un paso. Solo `HexagonalArchitectureTest` empieza en verde y **debe seguir en verde hasta el final**.
5. Para correr un solo paso: `./mvnw test -Dtest=Paso2CommandsTest`
6. Para levantar la API: `./mvnw spring-boot:run` → `http://localhost:8080`

> En PowerShell, `curl` es un alias de otro comando. Usen `curl.exe` o Git Bash.

**Datos semilla:** cliente `c1` (Ana Torres), productos `p1` (Mouse, 15) y `p2` (Teclado, 45).

---

## 4. Reglas del juego

- **Arquitectura hexagonal.** `HexagonalArchitectureTest` les avisa si una clase rompe una regla de dependencia: el dominio no depende de nada externo, los puertos solo dependen del dominio, y `application` no conoce a los adapters.
- **Programación reactiva.** Nada se ejecuta hasta que alguien se suscribe. Si llaman a `orderOutputPort.saveOrder(x);` sin encadenarlo, **nunca corre**. Encadenen con `flatMap` o `then` y devuelvan la cadena.
- **Errores de negocio:** se emiten con `Mono.error(new XxxException(...))`, no con `throw`.
- **Pistas sí, solución completa no.** Pueden pedirle una pista al facilitador. Pedir la solución completa les quita el ejercicio.

---

## 5. Qué deben entregar

1. Diagrama de la **arquitectura inicial** (CRUD tradicional: un modelo, un servicio).
2. Diagrama de la **arquitectura construida** (Command → Outbox → Projector → Read Model → Query), marcando qué clases son dominio, puertos, servicios y adapters.
3. Su **código** con `./mvnw test` en verde y una captura como evidencia.
4. Estructura final de los **Read Models** y por qué son dos con comportamientos distintos.
5. Código de los **command handlers** (`createOrder`, `payOrder`, `cancelOrder`).
6. Código de los **query handlers** (las cuatro queries).
7. **Evidencia del Paso 6:** los `curl` con `201` seguido de `404`.
8. Texto corto sobre **consistencia:** qué estrategia usarían para el escenario del Paso 6 y por qué.
9. Texto corto sobre **duplicados:** qué pasaba sin idempotencia, con evidencia de `orderCount = 2` al quitar la guarda.
10. **Hexagonal:** qué regla protege `HexagonalArchitectureTest`. Si hicieron el Paso 9, qué archivos cambiaron y cuáles no.
11. **Conclusión:** en qué Nivel de CQRS (1–5) clasifican lo construido y si lo recomendarían para un sistema real.

---

### Cómo enviar su trabajo

1. Hagan **Fork** de este repositorio en GitHub. Si usan Java 25, desmarquen *"Copy the main branch only"* para que el fork incluya la rama `java-25`.
2. Clonen **su fork** (no este repo) y trabajen ahí. Suban sus cambios con `git push`.
3. Al terminar, en su fork pulsen *Contribute → Open pull request*. La base debe ser `main` (Java 17/21) o `java-25` (Java 25).
4. Pongan en el título el nombre del equipo y los integrantes, por ejemplo `Equipo 3 – Ana, Luis, Marta`.
5. Adjunten en la descripción del PR los textos de los entregables (puntos 8, 9, 10 y 11) y las capturas.

---

## 6. Cómo se evalúa (100 puntos)

| Criterio | Puntos |
|---|---|
| Comprensión de CQRS (Command vs Query, por qué separar modelos) | 20 |
| Commands con reglas de negocio reales | 15 |
| Queries contra el modelo correcto | 10 |
| Read Model y projector vía outbox | 20 |
| Consistencia eventual reproducida y explicada | 10 |
| Idempotencia, DLQ y reconciliación | 15 |
| Arquitectura hexagonal (+ bonus Paso 9) | 10 |

**Umbrales:** 90–100 excelente · 70–89 sólido · 50–69 parcial · menos de 50, repetir con acompañamiento.

---

## 7. Consejos

- Hagan los pasos **en orden**. Cada uno prepara el siguiente.
- Lean el test de cada paso antes de escribir código: ahí está la especificación.
- Validen **antes** de guardar o publicar. Una orden inválida no debe dejar rastro en la outbox.
- Dejen `workshop.projector.enabled: false` en el `application.yml` después del Paso 6. Los Pasos 7 y 8 se prueban mejor con el projector apagado.
- Si tienen dudas de conceptos, pregunten. Si tienen dudas de código, pidan una pista.
