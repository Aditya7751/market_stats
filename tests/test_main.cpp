// Catch2 v2 needs exactly one translation unit to define the entry point.
// Keeping it alone in its own file means the (slow) main compilation happens
// once and does not get rebuilt every time a test changes.
#define CATCH_CONFIG_MAIN
#include <catch.hpp>
