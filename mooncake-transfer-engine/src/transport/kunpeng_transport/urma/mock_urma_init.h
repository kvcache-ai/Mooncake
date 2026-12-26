#pragma once

namespace mock_urma {

enum class InitFailure { None, Jfce, EpollRegistration, Jfc, Jfr };

// Only used by the mock-backed context initialization tests.
void failCreation(InitFailure stage, int call = 1);
bool failureTriggered();
int jfceDeleteCalls();
bool contextResourcesReleased();

}  // namespace mock_urma
