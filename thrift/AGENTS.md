# Thrift source placement

This directory is for the Thrift framework, runtime, framework-owned integrations, and their tests and fixtures.

Application- or service-specific code and Thrift schemas belong with their owning implementation, not in `thrift/`, even when they use Thrift annotations or preserve a `thrift.*` language namespace. For example, CDFW schemas belong in `fbcode/admarket/ads_post_impression_privacy/cdfw/if/`.

Put personal experiments in your own `users/` directory rather than a Thrift framework directory. Do not mistake framework-owned compiler fixtures or integration tests for application code.
