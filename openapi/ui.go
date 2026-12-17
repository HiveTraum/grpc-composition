package openapi

import (
	"bytes"
	"encoding/json"
	"html/template"
	"net/http"
	"strings"
)

// SwaggerUIVersion is the swagger-ui-dist release the default [UI] page
// loads. Swagger UI renders OpenAPI 3.1 documents since v5.
const SwaggerUIVersion = "5.36.0"

// Default assets: the pinned swagger-ui-dist release on a public CDN,
// guarded by Subresource Integrity hashes of the published npm files.
const (
	defaultAssetsURL    = "https://unpkg.com/swagger-ui-dist@" + SwaggerUIVersion
	defaultCSSIntegrity = "sha384-z/AtSaOHGn5MJ5auAHXUypohywlIWLBZo1jeGmhdpVIbCnFhxAH92cwdV41oyINc"
	defaultJSIntegrity  = "sha384-fUpRgC19yPykTqzdrUbdAg8NTiu16NEKf9U12J+IJWCg8/1mEI8f2+PEIz60Wyd+"
)

// Handler serves doc as application/json. The document is serialized
// once, at call time, so later changes to doc are not reflected; call it
// after all post-processing is done. It panics if doc cannot be
// serialized — a boot-time failure, like route validation.
//
//	doc := openapi.Generate(app, openapi.Info{Title: "users", Version: "1.0.0"})
//	app.Handle("GET /openapi.json", openapi.Handler(doc))
func Handler(doc *Document) http.Handler {
	data, err := json.Marshal(doc)
	if err != nil {
		panic("openapi: marshal document: " + err.Error())
	}
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	})
}

// UIConfig configures the page served by [UI]. The zero value is usable.
type UIConfig struct {
	// SpecURL is where the browser fetches the OpenAPI document from,
	// typically the route [Handler] is registered on. A relative URL is
	// resolved against the page URL. Defaults to "/openapi.json".
	SpecURL string

	// Title is the page title. Defaults to "API documentation".
	Title string

	// AssetsURL is the base URL holding swagger-ui.css and
	// swagger-ui-bundle.js. Defaults to the pinned [SwaggerUIVersion]
	// release on unpkg.com, loaded with Subresource Integrity checks.
	// Point it at a self-hosted copy of swagger-ui-dist for air-gapped
	// deployments or a strict Content-Security-Policy; integrity checks
	// are not applied to a custom URL.
	AssetsURL string
}

// UI serves a Swagger UI page that renders the OpenAPI document found at
// cfg.SpecURL. The page is a single static HTML document: the Swagger UI
// assets are loaded by the browser from cfg.AssetsURL, nothing is
// embedded in the binary.
//
//	app.Handle("GET /openapi.json", openapi.Handler(doc))
//	app.Handle("GET /docs", openapi.UI(openapi.UIConfig{}))
func UI(cfg UIConfig) http.Handler {
	data := uiData{
		Title:     cfg.Title,
		SpecURL:   cfg.SpecURL,
		AssetsURL: strings.TrimRight(cfg.AssetsURL, "/"),
	}
	if data.Title == "" {
		data.Title = "API documentation"
	}
	if data.SpecURL == "" {
		data.SpecURL = "/openapi.json"
	}
	if data.AssetsURL == "" {
		data.AssetsURL = defaultAssetsURL
		data.CSSIntegrity = defaultCSSIntegrity
		data.JSIntegrity = defaultJSIntegrity
	}

	var page bytes.Buffer
	if err := uiTemplate.Execute(&page, data); err != nil {
		panic("openapi: render UI page: " + err.Error())
	}
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(page.Bytes())
	})
}

type uiData struct {
	Title        string
	SpecURL      string
	AssetsURL    string
	CSSIntegrity string
	JSIntegrity  string
}

var uiTemplate = template.Must(template.New("ui").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Title}}</title>
<link rel="stylesheet" href="{{.AssetsURL}}/swagger-ui.css"{{if .CSSIntegrity}} integrity="{{.CSSIntegrity}}" crossorigin="anonymous"{{end}}>
</head>
<body>
<div id="swagger-ui"></div>
<script src="{{.AssetsURL}}/swagger-ui-bundle.js"{{if .JSIntegrity}} integrity="{{.JSIntegrity}}" crossorigin="anonymous"{{end}}></script>
<script>
window.onload = function () {
  window.ui = SwaggerUIBundle({url: {{.SpecURL}}, dom_id: "#swagger-ui", deepLinking: true});
};
</script>
</body>
</html>
`))
