-- Docker json-file records carry only the container id (in the tag); the name
-- is read once per container from its config.v2.json.
local names = {}

local function container_name(id)
  local name = names[id]
  if name == nil then
    name = ""
    local f = io.open("/var/lib/docker/containers/" .. id .. "/config.v2.json", "r")
    if f then
      name = string.match(f:read("*a"), '"Name":"/([^"]+)"') or ""
      f:close()
    end
    names[id] = name
  end
  return name
end

function add_container_name(tag, timestamp, record)
  local id = string.match(tag, "^docker%.(%x+)$")
  if not id then
    return 0, timestamp, record
  end
  record["container_name"] = container_name(id)
  return 2, timestamp, record
end

function trim_log(tag, timestamp, record)
  local line = record["log"]
  if type(line) ~= "string" then
    return 0, timestamp, record
  end
  record["log"] = string.gsub(line, "[\r\n]+$", "")
  return 2, timestamp, record
end
