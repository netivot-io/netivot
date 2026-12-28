package com.sec.interfaces.rest

import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get

fun Route.docsRoutes() {
    get("/openapi.yaml") {
        val spec = Thread.currentThread().contextClassLoader
            .getResourceAsStream("openapi/openapi.yaml")
            ?.bufferedReader(Charsets.UTF_8)
            ?.use { it.readText() }
            ?: return@get call.respondText("OpenAPI spec not found", status = HttpStatusCode.NotFound)

        call.respondText(spec, contentType = ContentType.parse("application/yaml"))
    }

    get("/docs") {
        val html = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
              <meta charset="UTF-8" />
              <meta name="viewport" content="width=device-width, initial-scale=1.0" />
              <title>Netivot API Docs</title>
              <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
            </head>
            <body>
              <div id="swagger-ui"></div>
              <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
              <script>
                window.onload = async () => {
                  if (typeof SwaggerUIBundle !== 'undefined') {
                    SwaggerUIBundle({
                      url: '/openapi.yaml',
                      dom_id: '#swagger-ui',
                      persistAuthorization: true,
                      filter: true,
                      displayRequestDuration: true
                    });
                  } else {
                    const el = document.getElementById('swagger-ui');
                    const spec = await fetch('/openapi.yaml').then(r => r.text());
                    el.style.cssText = 'font-family:monospace;background:#090d16;color:#e2e8f0;padding:24px;min-height:100vh;';
                    el.innerHTML = '<h2>OpenAPI 3.1 (Air-Gap Offline Spec)</h2><p><a href="/openapi.yaml" style="color:#38bdf8">Download openapi.yaml</a></p><pre style="white-space:pre-wrap;background:#0c1220;padding:16px;border-radius:8px;overflow:auto;"></pre>';
                    el.querySelector('pre').textContent = spec;
                  }
                };
              </script>
            </body>
            </html>
        """.trimIndent()
        call.respondText(html, contentType = ContentType.Text.Html)
    }

    get("/asyncapi.yaml") {
        val spec = Thread.currentThread().contextClassLoader
            .getResourceAsStream("asyncapi/asyncapi.yaml")
            ?.bufferedReader(Charsets.UTF_8)
            ?.use { it.readText() }
            ?: return@get call.respondText("AsyncAPI spec not found", status = HttpStatusCode.NotFound)

        call.respondText(spec, contentType = ContentType.parse("application/yaml"))
    }

    get("/asyncapi") {
        val html = """
            <!DOCTYPE html>
            <html lang="en">
            <head>
              <meta charset="UTF-8" />
              <meta name="viewport" content="width=device-width, initial-scale=1.0" />
              <title>Netivot AsyncAPI Docs</title>
              <link rel="stylesheet" href="https://unpkg.com/@asyncapi/react-component@1/styles/default.min.css" />
            </head>
            <body>
              <div id="asyncapi"></div>
              <script src="https://unpkg.com/@asyncapi/react-component@1/browser/standalone/index.js"></script>
              <script>
                window.onload = async () => {
                  const target = document.getElementById('asyncapi');
                  if (typeof AsyncApiStandalone !== 'undefined') {
                    AsyncApiStandalone.render({
                      schema: { url: '/asyncapi.yaml', options: { method: 'GET' } },
                      config: { show: { sidebar: true } }
                    }, target);
                  } else {
                    const spec = await fetch('/asyncapi.yaml').then(r => r.text());
                    target.style.cssText = 'font-family:monospace;background:#090d16;color:#e2e8f0;padding:24px;min-height:100vh;';
                    target.innerHTML = '<h2>AsyncAPI 3.0 (Air-Gap Offline Spec)</h2><p><a href="/asyncapi.yaml" style="color:#38bdf8">Download asyncapi.yaml</a></p><pre style="white-space:pre-wrap;background:#0c1220;padding:16px;border-radius:8px;overflow:auto;"></pre>';
                    target.querySelector('pre').textContent = spec;
                  }
                };
              </script>
            </body>
            </html>
        """.trimIndent()
        call.respondText(html, contentType = ContentType.Text.Html)
    }
}
