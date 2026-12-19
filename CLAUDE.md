# CLAUDE.md — grpc-composition

## What this is

**grpc-composition** — тонкий Go-фреймворк для построения API Composition / BFF layer поверх unary gRPC сервисов.

Репо содержит и код фреймворка, и его продуктовое видение (`README.md`). Видение — источник истины для scope, принципов и roadmap. Когда меняется публичный API — синхронно правится `README.md` (включая секцию Implementation Status).

## Layout

- `README.md` — vision: scope, principles, Implementation Status, open questions
- `app.go` — `App`: роутер (`Get`/`Post`/`Put`/`Patch`/`Delete` принимают только pattern и возвращают `*Endpoint`, цепочка начинается с `Endpoint.Call`; `Handle` — для `Aggregate` и чужих хендлеров; сам `http.Handler`) + сквозные концерны (проброс метаданных), реестр операций (`Operations`) и boot-валидация path-биндеров (для каждого вызова цепочки, через `Route.onStep`). `Endpoint` занимает pattern в mux сразу; без `Call` отвечает 500
- `composition.go`, `errors.go` — core: `Binder` (интерфейс) + `BinderFunc`, `PathExtractor`, gRPC→HTTP error mapping (включая `MapReasons`), protojson-опции сериализации; отказ биндера: 400 по умолчанию, 413 для `http.MaxBytesError`, свой код через `Reject` / `StatusError` (`bindProblem`); при 204/304 тело не пишется (`bodyAllowed`)
- `chain.go` — цепочки вызовов, единственный способ собрать ручку: `Call` (пакетный — для чужих роутеров) → `.Then(method, from, binders...)` (следующая стадия, `from` видит все предыдущие результаты) / `.And(method, binders...)` (параллельно с предыдущим вызовом, та же стадия) / `.RejectIf(check)` (проверка по запросу и результатам после текущей стадии, до следующего вызова; ошибка идёт путём отказа биндера — `Reject` задаёт код, иначе 400; вызовом не считается, хранится в `Route.checks` по стадиям) / `.Optional(codes...)` (к только что добавленному вызову) / `.Map[Out]` (без `Map` ответ — результат последнего вызова). Типы `Chain1..Chain4` — тонкие типизированные фасады над одним нетипизированным `Route` (стадии + `[]any` результатов); арность живёт в типах, а не в именах, т.к. variadic generics в Go нет. Опции `Route` (`OnSuccess`/`WithErrorMapper`/`WithMarshalOptions`/`Doc`) возвращают `*Route` и закрывают цепочку. Все биндеры всех вызовов отрабатывают до первого gRPC-вызова
- `aggregate.go` — `Aggregate`: escape hatch для ручных хендлеров (в OpenAPI не попадает)
- `spec.go` — метаданные для генерации доков: `ParamSpec`/`BodySpec`, `Doc`, `OperationInfo`
- `bind/` — биндеры (`Path`, `Query`, `Header`, `Body*` с лимитом размера, `Ctx` + типизированные `*Int32`/`*Int64`/`*Bool`/`*As`); каждый несёт спеку через `paramBinder`/`bodyBinder` (`binder.go`). Поля сервера: конструкторы один раз вызывают сеттер на пустом сообщении с пробным значением (`probeFields`/`probeTyped`) и отдают занятые скалярные поля через `composition.FieldSetter`; `Call`/`Then`/`And` (`arrangeBinders` в `composition.go`) ставят биндеры тела первыми, затем очищают эти поля и поля из `bind.ServerSet` (явный запасной вариант), в `OperationInfo.Body.ServerSet` — их объединение, схемы тела строятся без них
- `openapi/` — генерация OpenAPI 3.1 из `App.Operations()`: документ (`openapi.go`), схемы из proto-дескрипторов (`protoschema.go`) и DTO-рефлексии (`reflectschema.go`), HTTP-хендлеры `Handler` (JSON) и `UI` (страница Swagger UI, ассеты с CDN по закреплённой `SwaggerUIVersion` + SRI-хеши из npm-тарбола — при апгрейде версии пересчитать оба хеша) в `ui.go`; тесты — `openapi_test.go` там же
- `mcp/` — MCP-инструменты из `App.Operations()` (`AddTools`): схемы берутся из `openapi.Generate` по одной операции (ссылки на компоненты переезжают в `$defs`), вызов инструмента — петля HTTP-запросом в `upstream`; опции `Exclude`, `ForwardHeaders`, `WithRequest`, `Argument` (свой необязательный аргумент в схеме каждого инструмента; имя, занятое параметром операции, уступает ему). Единственный пакет, импортирующий MCP SDK (`github.com/modelcontextprotocol/go-sdk`, алиас `sdk`); тесты — `mcp_test.go` (testify, in-memory транспорт SDK)
- `composition_test.go` — все тесты ядра (внешний пакет `composition_test`)
- `examples/basic/` — runnable end-to-end demo (real `.proto` + bufconn gRPC server), включая `/openapi.json`, `/docs` (Swagger UI) и `/mcp` (инструменты MCP)
- `examples/multiservice/` — два независимых gRPC-сервера (`userpb`, `orderpb`, у каждого свой bufconn + `ClientConn`) за одним API: прокси в оба, параллельный fan-out (`.Call(...).And(...)`), последовательная композиция с optional-вызовом (`.Call(...).Then(...).Optional(codes.NotFound)`); тесты подменяют один бэкенд фейком
- `.github/workflows/ci.yml` — CI на push в `main` и PR: job `test` (gofmt, `go mod tidy` без диффа, `go vet`, `go build`, `go test -race`) и job `proto` (перегенерация `*.pb.go` protoc 3.21.12 из apt ubuntu-24.04 + плагины выше, падает при дрифте). Версия Go берётся из `go.mod`

## Operating rules

- README — английский (репо публичный, OSS-аудитория). CLAUDE.md и assistant-facing заметки — русский. Идентификаторы, экспортируемое API, godoc-комментарии — английский.
- Module path: `github.com/HiveTraum/grpc-composition`. Не переименовывать без обновления всех `*.go`, `go.mod`, `.proto` (через `option go_package`) и перегенерации `*.pb.go`.
- Базовый роутер — `net/http` 1.22+ (`r.PathValue`). Chi/прочие — через `composition.SetDefaultPathExtractor` (один setter в `main`).
- Wire format для proto-сообщений — `protojson` (не `encoding/json`).
- `bind/` зависит только от stdlib и корневого `composition` пакета. **Никакого** chi или других роутеров в импортах.
- Не добавлять фичи вне текущего этапа roadmap'а, даже если «недолго».
- Setter в `bind.Path` / `bind.Query` возвращает `error`. Парс-ошибки автоматически бабблят как HTTP 400 c префиксом имени параметра.

## Toolchain notes

- `go.mod` указывает `go 1.27.0` — минимум задаётся **generic methods** (`Endpoint.Call`, `ChainN.Then`/`And`/`Map[Out]`, `WithErrorMapper[Body]`), фолбэка на 1.26 нет. С `GOTOOLCHAIN=auto` (дефолт) Go скачивает 1.27 и собирает корректно. **Не понижать** — локальный `/usr/local/go` (1.23.4) сломан, см. auto-memory `env-go-install-broken`.
- `go vet ./...` чистый — держать так (CI проверяет). `gofmt` в PATH — от сломанного 1.23, форматировать через `go fmt ./...` или `$(go env GOROOT)/bin/gofmt`. HTTP-запросы в `composition_test.go` делать через хелперы `doGet`/`doPost`/`doReq` (fatal на transport error, тело закрывается в `t.Cleanup`) и декодировать через `decodeJSON`, а не `resp, _ := http.Get(...)`.
- `protoc-gen-go` (v1.34.2) уже установлен в `/usr/local/bin/protoc-gen-go` (из официального release tarball protobuf-go).
- `protoc-gen-go-grpc` (v1.5.1) уже установлен в `/usr/local/bin/protoc-gen-go-grpc` (собран из `/tmp/grpc-go-src/cmd/protoc-gen-go-grpc` с `GOTOOLCHAIN=go1.25.0`).
- Если плагинов нет (свежее окружение): с go 1.27 работает `GOBIN=/tmp/gobin go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2` и `google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1` (запускать вне репо), затем `PATH=/tmp/gobin:$PATH protoc ...`.

## Регенерация proto-кода

После любого изменения `.proto`:

```bash
cd examples/basic
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       userpb/user.proto
```

Для `examples/multiservice` — то же из `examples/multiservice` с `userpb/user.proto orderpb/order.proto`. Генерация воспроизводима байт-в-байт с protoc 3.21.12 (`apt-get install protobuf-compiler`) + плагины выше.

Сгенерированные `*.pb.go` / `*_grpc.pb.go` коммитятся в репо.

## Test conventions

- Все тесты в `composition_test.go`, пакет `composition_test` (external test package).
- Mock gRPC client — обычный Go-struct с методами в сигнатуре `func(ctx, *Req, ...grpc.CallOption) (*Resp, error)`. **Не нужен** реальный `grpc.ClientConn` для unit-тестов.
- Для проверки `protojson` пути используется `google.golang.org/protobuf/types/known/wrapperspb` — `StringValue` это настоящий `proto.Message`, кодгена не нужно.
- `examples/basic` запускает in-process gRPC server через `google.golang.org/grpc/test/bufconn` — без сетевых портов на стороне gRPC, только HTTP-сервер на `:8080`.

## Commands

- `go build ./...`
- `go test ./...`
- `go run ./examples/basic` — поднимет HTTP на `:8080` поверх in-process gRPC
