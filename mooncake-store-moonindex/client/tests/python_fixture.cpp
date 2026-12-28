#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include "host_buffers.h"
#include "route_peer.h"

namespace py = pybind11;
using mooncake::moonindex::test::RoutePeer;

// Not installed. These are the same CPU buffers and TCP listeners as the
// native tests, running in the interpreter that imports the real _store.
PYBIND11_MODULE(_moonindex_test, m) {
    m.def("enable_host_buffers", mooncake::moonindex::test::EnableHostBuffers);
    m.def("failed", [] { return ::testing::Test::HasFailure(); });
    py::class_<RoutePeer>(m, "Peer")
        .def(py::init<>())
        .def("listen",
             [](RoutePeer& peer, const std::string& epoch) {
                 return peer.Listen(epoch).address;
             })
        .def(
            "stop", [](RoutePeer& peer) { peer.server->Stop(); },
            py::call_guard<py::gil_scoped_release>())
        .def("published",
             [](RoutePeer& peer) {
                 std::lock_guard lock(peer.mutex);
                 std::vector<std::string> keys;
                 for (const auto& [key, entry] : peer.entries) {
                     if (entry.published) keys.push_back(key);
                 }
                 return keys;
             })
        .def("exist_budget_ms",
             [](RoutePeer& peer) { return peer.exist_budget_ms.load(); })
        .def("counts", [](RoutePeer& peer) {
            return py::make_tuple(peer.starts.load(), peer.ends.load(),
                                  peer.gets.load(), peer.exists.load());
        });
}
