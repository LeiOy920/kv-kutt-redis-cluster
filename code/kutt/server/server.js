const env = require("./env");

const cookieParser = require("cookie-parser");
const passport = require("passport");
const express = require("express");
const session = require("cookie-session");
const helmet = require("helmet");
const path = require("node:path");
const hbs = require("hbs");

const helpers = require("./handlers/helpers.handler");
const renders = require("./handlers/renders.handler");
const asyncHandler = require("./utils/asyncHandler");
const locals = require("./handlers/locals.handler");
const links = require("./handlers/links.handler");
const routes = require("./routes");
const utils = require("./utils");


// run the cron jobs
// the app might be running in cluster mode (multiple instances) so run the cron job only on one cluster (the first one)
// NODE_APP_INSTANCE variable is added by pm2 automatically, if you're using something else to cluster your app, then make sure to set this variable
if (require.main === module && env.NODE_APP_INSTANCE === 0) {
  require("./cron");
}

// intialize passport authentication library
require("./passport");

// create express app
const app = express();

// this tells the express app that it's running behind a proxy server
// and thus it should get the IP address from the proxy server
if (env.TRUST_PROXY) {
  app.set("trust proxy", true);
}

app.use(helmet({ contentSecurityPolicy: false }));
app.use(cookieParser());
app.use(require("../../contracts").defaults.paths.invalidate, express.json({ limit: "4mb" }));
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

const kvRuntime = require("./kv");
kvRuntime.register(app);

// use cookie sessions only when OIDC is enabled
// because only OIDC is using it
if (env.OIDC_ENABLED) {
  app.use(session({
    keys: [env.JWT_SECRET],
    maxAge: 1000 * 60 * 60 * 24 * 7, // expire after seven days
  }));
}

// serve static
app.use("/images", express.static("custom/images"));
app.use("/css", express.static("custom/css", { extensions: ["css"] }));
app.use(express.static("static"));

app.use(passport.initialize());
app.use(locals.isHTML);
app.use(locals.config);

// template engine / serve html

app.set("view engine", "hbs");
app.set("views", [
  path.join(__dirname, "../custom/views"),
  path.join(__dirname, "views"),
]);
utils.registerHandlebarsHelpers();

// if is custom domain, redirect to the set homepage
app.use(asyncHandler(links.redirectCustomDomainHomepage));

// render html pages
app.use("/", routes.render);

// handle api requests
app.use("/api/v2", routes.api);
app.use("/api", routes.api);

// finally, redirect the short link to the target
app.get("/:id", asyncHandler(links.redirect));

// 404 pages that don't exist
app.get("*", renders.notFound);

// handle errors coming from above routes
app.use(helpers.error);
  
if (require.main === module) {
  let server, closing = false;
  async function shutdown(code) {
    if (closing) return;
    closing = true;
    setTimeout(() => process.exit(1), 9000).unref();
    const listening = server?.listening;
    try {
      if (listening) await new Promise(resolve => server.close(resolve));
      await kvRuntime.close();
      // Bull may still be initializing if startup failed before HTTP listen.
      if (listening) {
        await require("./queues").visit.close?.();
        require("./redis").client?.disconnect();
        await require("./knex").destroy();
      }
    } catch {
      console.error("Kutt shutdown failed");
      code = 1;
    }
    process.exit(code);
  }

  function startupFailed() {
    console.error("Kutt startup failed during KV initialization or HTTP listen");
    return shutdown(1);
  }
  process.on("SIGINT", () => shutdown(0));
  process.on("SIGTERM", () => shutdown(0));
  async function start() {
    await kvRuntime.start();
    if (closing) return;
    server = app.listen(env.PORT, () => {
      console.log(`> Ready on http://localhost:${env.PORT}`);
    });
    server.on("error", startupFailed);
  }
  start().catch(startupFailed);
}

module.exports = app;
