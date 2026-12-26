# syntax=docker/dockerfile:1.7

# ─────────────────────────────────────────────────────────────────────────
# Build stage: gradle 빌드 + 런타임 의존성 모으기
# ─────────────────────────────────────────────────────────────────────────
FROM gradle:8.10-jdk21 AS build
WORKDIR /app

# 의존성 변경이 거의 없으므로 먼저 복사해 캐시 레이어 분리
COPY --chown=gradle:gradle build.gradle settings.gradle ./
COPY --chown=gradle:gradle gradle gradle
RUN gradle --no-daemon dependencies > /dev/null 2>&1 || true

COPY --chown=gradle:gradle src src
RUN gradle --no-daemon clean build -x test

# application 플러그인이 없으므로 산출물 jar + 의존성 jar 를 한 폴더로 모은다
RUN mkdir -p /out/lib && \
    cp build/libs/*.jar /out/lib/ && \
    find "$HOME/.gradle/caches/modules-2/files-2.1" -name '*.jar' \
         -exec cp -n {} /out/lib/ \;

# ─────────────────────────────────────────────────────────────────────────
# Runtime stage
# ─────────────────────────────────────────────────────────────────────────
FROM eclipse-temurin:21-jre

WORKDIR /app
COPY --from=build /out/lib /app/lib

EXPOSE 8080

# 사용 예
#   (a) 호스트 전체 CPU 사용, Netty 기본 워커
#       docker run --rm -p 8080:8080 async-cpu-demo
#
#   (b) 컨테이너에 CPU 2개만 노출 (JVM 이 cgroup 으로 자동 인식)
#       → Netty 기본 워커 = availableProcessors() * 2 = 4
#       docker run --rm --cpus=2 -p 8080:8080 async-cpu-demo
#
#   (c) 워커 수를 명시 (Server.java 의 -Dworkers 와 1:1 매핑)
#       docker run --rm -e WORKERS=1 -p 8080:8080 async-cpu-demo
#
#   (d) 둘 다: CPU 2개 환경에서 워커는 1개로 강제 — EventLoop 점유 효과 극대화
#       docker run --rm --cpus=2 -e WORKERS=1 -p 8080:8080 async-cpu-demo
#
# 호출:
#   curl 'http://localhost:8080/sum?n=5000000000'
#   curl 'http://localhost:8080/mem?n=10000000'
ENV JAVA_OPTS=""
ENV WORKERS=""

# WORKERS 가 비어 있으면 -Dworkers 자체를 붙이지 않아 Server.java 의
# "미지정 = Netty 기본" 분기로 들어가게 한다.
ENTRYPOINT ["sh","-c","exec java ${JAVA_OPTS} ${WORKERS:+-Dworkers=$WORKERS} -cp '/app/lib/*' my.zollin.async.Server"]
