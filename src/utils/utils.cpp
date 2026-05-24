#include "utils.h"

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>

namespace mini_fs {
namespace utils {

std::string GenerateDataID() {
  static boost::uuids::random_generator gen;
  return boost::uuids::to_string(gen());
}

}  // namespace utils
}  // namespace mini_fs