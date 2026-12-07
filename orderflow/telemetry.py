"""Logs, metrics and traces for the workers."""

import logging

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    ConsoleSpanExporter,
    SimpleSpanProcessor,
)
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig


def one_line(span):
    ms = (span.end_time - span.start_time) / 1e6
    return f"span {span.name} {ms:.0f} ms\n"


def setup_logging():
    fmt = "%(levelname)s %(name)s: %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt)


def setup_tracing():
    exporter = ConsoleSpanExporter(formatter=one_line)
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)


def runtime(metrics_port):
    address = f"127.0.0.1:{metrics_port}"
    metrics = PrometheusConfig(bind_address=address)
    return Runtime(telemetry=TelemetryConfig(metrics=metrics))
