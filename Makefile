TARGETS = nfs_client nfs_manager nfs_console

SOURCES = nfs_client.cpp nfs_manager.cpp nfs_console.cpp

all: $(TARGETS)

nfs_client: nfs_client.cpp
	g++ -o $@ $^

nfs_manager: nfs_manager.cpp
	g++ -o $@ $^ -pthread

nfs_console: nfs_console.cpp
	g++ -o $@ $^

clean:
	rm -f $(TARGETS)