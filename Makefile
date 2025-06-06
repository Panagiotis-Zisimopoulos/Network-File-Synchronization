TARGETS = nfs_client nfs_manager

SOURCES = nfs_client.cpp nfs_manager.cpp

all: $(TARGETS)

nfs_client: nfs_client.cpp
	g++ -o $@ $^

nfs_manager: nfs_manager.cpp
	g++ -o $@ $^ -pthread

clean:
	rm -f $(TARGETS)