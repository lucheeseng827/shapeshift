# Backstage for track 06: a stock app made by @backstage/create-app, with the scaffolder's Gitea
# actions added, so a Software Template can create a stream's repository in the kit's Gitea.
# Nothing of shapeshift's is built into it: the template and the catalog's entities are read
# from the platform repository in Gitea, as a team's own Backstage would read them.
#
# BUILD CONTEXT = this directory:
#   docker build -t shapeshift-lab-backstage:dev workshop/kit/backstage
#
# The first build takes about fifteen minutes and needs the network (npm); later builds reuse the
# cache. create-app is pinned; the packages it asks for are resolved when the image is built.

FROM docker.io/library/node:24-bookworm-slim AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends git python3 g++ make libsqlite3-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*
RUN corepack enable
WORKDIR /src
ENV BACKSTAGE_APP_NAME=backstage
RUN echo backstage | npx -y @backstage/create-app@0.9.5 --path /src/app --skip-install
WORKDIR /src/app
RUN --mount=type=cache,target=/root/.yarn/berry/cache \
    yarn install
# The scaffolder's Gitea actions (publish:gitea) and Gitea as a source of catalog files.
RUN --mount=type=cache,target=/root/.yarn/berry/cache \
    yarn --cwd packages/backend add @backstage/plugin-scaffolder-backend-module-gitea@^0.2.28 \
 && sed -i "s#^backend.add(import('@backstage/plugin-scaffolder-backend-module-github'));#&\nbackend.add(import('@backstage/plugin-scaffolder-backend-module-gitea'));#" packages/backend/src/index.ts \
 && grep -q "scaffolder-backend-module-gitea" packages/backend/src/index.ts
RUN yarn tsc && yarn build:backend

FROM docker.io/library/node:24-bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends libsqlite3-dev git ca-certificates \
 && rm -rf /var/lib/apt/lists/*
USER node
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build --chown=node:node /src/app/.yarn ./.yarn
COPY --from=build --chown=node:node /src/app/.yarnrc.yml /src/app/backstage.json /src/app/yarn.lock /src/app/package.json ./
COPY --from=build --chown=node:node /src/app/packages/backend/dist/skeleton.tar.gz ./
RUN tar xzf skeleton.tar.gz && rm skeleton.tar.gz
RUN --mount=type=cache,target=/home/node/.cache/yarn,sharing=locked,uid=1000,gid=1000 \
    yarn workspaces focus --all --production && rm -rf "$(yarn cache clean)"
COPY --from=build --chown=node:node /src/app/packages/backend/dist/bundle.tar.gz /src/app/app-config.yaml ./
RUN tar xzf bundle.tar.gz && rm bundle.tar.gz
COPY --chown=node:node app-config.kit.yaml ./
RUN mkdir -p /app/data
EXPOSE 7007
CMD ["node", "packages/backend", "--config", "app-config.yaml", "--config", "app-config.kit.yaml"]
