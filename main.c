#define _XOPEN_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <sys/wait.h>
#include <sys/stat.h>

#define MAX_BOOKINGS 100
#define TIMEOUT_SECONDS 20
#define FIFO_NAME "/tmp/customer_fifo"
#define FILENAME "input.txt"

typedef struct {
    int id;
    char name[50];
    char phone[20];
    int seatNumber;
    time_t expiry;
    int confirmed;
    int active;
}Booking;

typedef struct {
    Booking bookingQueue[MAX_BOOKINGS];
    int bookingCount;
    pthread_mutex_t lock;
}SharedMemory;

SharedMemory shared;
int nextBookingID = 1;
pthread_mutex_t idLock = PTHREAD_MUTEX_INITIALIZER;
sem_t customerSemaphore;

time_t get_current_time() {
    return time(NULL);
}

int seat_already_booked(int seat) {
    for (int i = 0; i < shared.bookingCount; i++) {
        Booking* b = &shared.bookingQueue[i];
        if (b->seatNumber == seat && b->active && (!b->confirmed || b->confirmed)) {
            return 1;
        }
    }
    return 0;
}

void clear_screen() {
    sleep(2);
    system("clear");
}

int register_booking(int id, const char* name, const char* phone, int seatNumber) {
    pthread_mutex_lock(&shared.lock);

    if (seat_already_booked(seatNumber)) {
        printf("[Thread %lu] [Booking] Seat %d already booked or held by another customer.\n", pthread_self(), seatNumber);
        pthread_mutex_unlock(&shared.lock);
        return -1;
    }

    if (shared.bookingCount < MAX_BOOKINGS) {
        Booking* b = &shared.bookingQueue[shared.bookingCount];
        b->id = id;
        strncpy(b->name, name, sizeof(b->name));
        strncpy(b->phone, phone, sizeof(b->phone));
        b->seatNumber = seatNumber;
        b->expiry = get_current_time() + TIMEOUT_SECONDS;
        b->confirmed = 0;
        b->active = 1;

        printf("[Thread %lu] [Booking] Seat %d held for Booking ID: %d (%s). Confirm within %d seconds.\n", pthread_self(), seatNumber, id, name, TIMEOUT_SECONDS);

        shared.bookingCount++;
        pthread_mutex_unlock(&shared.lock);
        return 1;
	} 
	else {
        	printf("[Thread %lu] [Booking] Booking queue full!\n", pthread_self());
    	}
    	
    	pthread_mutex_unlock(&shared.lock);
        return 0;
}

void confirm_booking(int id) {
    pthread_mutex_lock(&shared.lock);
    
    for (int i = 0; i < shared.bookingCount; i++) {
        Booking* b = &shared.bookingQueue[i];
        if (b->id == id && b->active) {
            if (b->confirmed) {
                printf("[Thread %lu] [Confirmation] Booking ID %d is already confirmed.\n", pthread_self(), id);
                pthread_mutex_unlock(&shared.lock);
                return;
            }
            if (get_current_time() > b->expiry) {
                printf("[Thread %lu] [Confirmation] Booking ID %d expired! Cannot confirm.\n", pthread_self(), id);
                pthread_mutex_unlock(&shared.lock);
                return;
            }

            char answer[10];
            printf("Have you made the payment? (yes/no): ");
            scanf("%s", answer);
            if (strcmp(answer, "yes") != 0) {
                printf("[Thread %lu] [Confirmation] Cannot confirm without payment.\n", pthread_self());
                pthread_mutex_unlock(&shared.lock);
                return;
            }

		
	    b->confirmed = 1;
            printf("[Thread %lu] [Confirmation] Booking ID %d confirmed successfully!\n", pthread_self(), id);
            
            FILE *file = fopen(FILENAME, "a");

		if (!file) {
		    perror("Failed to open data.txt");
		    pthread_mutex_unlock(&shared.lock);
		    return;
		}

	char timebuf[64];
	struct tm *tm_info = localtime(&b->expiry);
	strftime(timebuf, sizeof(timebuf), "%Y-%m-%d %H:%M:%S", tm_info);

	fprintf(file, "%d,%s,%s,%d,%s,%d,%d\n", b->id, b->name, b->phone, b->seatNumber, timebuf, b->confirmed, b->active);

	fclose(file);
	
            pthread_mutex_unlock(&shared.lock);
        
            return;
        }
    }
    printf("[Thread %lu] [Confirmation] Booking ID %d not found.\n", pthread_self(), id);
    pthread_mutex_unlock(&shared.lock);
}

void view_bookings() {
    pthread_mutex_lock(&shared.lock);
    printf("\n[Thread %lu] --- Current Bookings ---\n", pthread_self());
    for (int i = 0; i < shared.bookingCount; i++) {
        Booking* b = &shared.bookingQueue[i];
        if (!b->active) continue;
        int time_left = (int)difftime(b->expiry, get_current_time());
        printf("ID: %d | Name: %s | Phone: %s | Seat: %d | Expires in: %d sec | Status: %s\n",
               b->id, b->name, b->phone, b->seatNumber, time_left > 0 ? time_left : 0, b->confirmed ? "Confirmed" : "Pending");
    }
    printf("-------------------------------\n\n");
    pthread_mutex_unlock(&shared.lock);
}

void* expiry_monitor(void* arg) {
    while (1) {
        sleep(1);
        pthread_mutex_lock(&shared.lock);
        for (int i = 0; i < shared.bookingCount; i++) {
            Booking* b = &shared.bookingQueue[i];
            if (b->active && !b->confirmed && get_current_time() > b->expiry) {
                printf("[Monitor] Booking ID %d for seat %d expired and canceled.\n", b->id, b->seatNumber);
                b->active = 0;
            }
        }
        pthread_mutex_unlock(&shared.lock);
    }
    return NULL;
}

pthread_mutex_t menuMutexLock;

void* thread_func(void* arg) {
    int customerID = *((int*)arg);
    sem_wait(&customerSemaphore);
    //pthread_mutex_lock(&menuMutexLock);

    int myBookingID = -1;

    clear_screen();
    printf("[Thread %lu] Customer %d starting automated booking\n", pthread_self(), customerID);

    if (myBookingID == -1) {
        char name[50], phone[20];
        int seat = (customerID % 50) + 1;

	pthread_mutex_lock(&menuMutexLock);
        sprintf(name, "Customer%d", customerID);
        sprintf(phone, "99999%04d", customerID);

        pthread_mutex_lock(&idLock);
        myBookingID = nextBookingID++;
        pthread_mutex_unlock(&idLock);

        int ret = register_booking(myBookingID, name, phone, seat);
        if (ret == -1) {
            printf("[Thread %lu] Customer %d Booking failed.\n", pthread_self(), customerID);
            myBookingID = -1;
        } else {
            printf("[Thread %lu] Customer %d Registered Booking ID %d.\n", pthread_self(), customerID, myBookingID);
        }
        pthread_mutex_unlock(&menuMutexLock);
    }

    sleep(1);

    if (myBookingID != -1) {
        confirm_booking(myBookingID);
        printf("[Thread %lu] Customer %d Confirmed Booking ID %d.\n", pthread_self(), customerID, myBookingID);
        myBookingID = -1;
    }

    sleep(1);

    view_bookings();

    printf("[Thread %lu] Customer %d exiting automated booking system.\n", pthread_self(), customerID);

    //pthread_mutex_unlock(&menuMutexLock);
    sem_post(&customerSemaphore);
    return NULL;
}

void load_bookings(const char* filename) {
    
    FILE* file = fopen(filename, "r");
    if (!file) {
        perror("Could not open data.txt for reading");
        return;
    }

    char line[256];
    shared.bookingCount = 0;
    nextBookingID = 1;

    while (fgets(line, sizeof(line), file)) {
        Booking b;
        char expiryStr[64];

        int fields = sscanf(line, "%d,%49[^,],%19[^,],%d,%63[^,],%d,%d", &b.id, b.name, b.phone, &b.seatNumber, expiryStr, &b.confirmed, &b.active);

        if (fields == 7) {
            struct tm tm_info;
            if (strptime(expiryStr, "%Y-%m-%d %H:%M:%S", &tm_info)) {
                b.expiry = mktime(&tm_info);
            } else {
                b.expiry = get_current_time();
            }

            shared.bookingQueue[shared.bookingCount++] = b;

            if (b.id >= nextBookingID) {
                nextBookingID = b.id + 1;
            }
        }
    }

    fclose(file);

}

int main() {

    shared.bookingCount = 0;
    pthread_mutex_init(&shared.lock, NULL);
    pthread_mutex_init(&menuMutexLock, NULL);
	
    load_bookings(FILENAME);

    // Create Named Pipe
    mkfifo(FIFO_NAME, 0666);

    pid_t p = fork();

    if (p < 0) {
        perror("Fork failed");
        return -1;
    }

    if (p > 0) {	// Parent Process
        
        int numCustomers, maxCustomers;
        	
        bool flag=false;
        
        do{
        	printf("Enter max customers allowed simultaneously: ");
        	scanf("%d", &maxCustomers);
        	
        	if(maxCustomers<0){
        		printf("Invalid number of simulatneous customer(s) entered i.e., (negative number)\n\n");
        		continue;
        	}
        	else if(maxCustomers==0){
        		printf("Number of simultaneous customer(s) cannot be zero(0)\n\n");
        		continue;
        	}
        	
        	do{
        		printf("\nEnter total number of customers: ");
        		scanf("%d", &numCustomers);
        	
        		if(numCustomers<0){
        			printf("Invalid total number of customer(s) entered i.e., (negative number)\n\n");
        			continue;
        		}
        		
        		else if(numCustomers==0){
        			printf("Total number of customer(s) cannot be zero(0)\n\n");
        			continue;
        		}
        		
        		flag=true;	
        	}while(!flag);
        	
        	flag=true;
	}while(!flag);
	
        // Open FIFO in write mode
        int fd = open(FIFO_NAME, O_WRONLY);
        if (fd == -1) {
            perror("Failed to open FIFO for writing");
            exit(EXIT_FAILURE);
        }

        int values[2] = {maxCustomers, numCustomers};
        
        ssize_t bytesWritten= write(fd, &values, sizeof(values));
        
        if(bytesWritten<0){
        	printf("Error writing to the FIFO\n");
        	close(fd);
        	return -1;
        }
        close(fd);

        // Wait for child
        wait(NULL);

        unlink(FIFO_NAME);
    }

    else {	// Child Process
        
        // Read from FIFO
        int fd = open(FIFO_NAME, O_RDONLY);
        if (fd == -1) {
            perror("Failed to open FIFO for reading\n");
            exit(EXIT_FAILURE);
        }

        int values[2];
        ssize_t bytesRead= read(fd, &values, sizeof(values));
        
        if(bytesRead<0){
        	printf("Error reading from the FIFO\n");
        	close(fd);
        	return -1;
        }
        
        close(fd);

        int maxCustomers = values[0];
        int numCustomers = values[1];

        sem_init(&customerSemaphore, 0, maxCustomers);

        pthread_t monitorThread;
        int rc= pthread_create(&monitorThread, NULL, expiry_monitor, NULL);
        
        if(rc!=0){
        	printf("Error creating the thread\n");
        	return -1;
        }

        pthread_t threads[numCustomers];
        int threadIds[numCustomers];
        for (int i = 0; i < numCustomers; i++) {
            threadIds[i] = i + 1;
            rc=pthread_create(&threads[i], NULL, thread_func, (void *)&threadIds[i]);
       	    
       	    if(rc!=0){
        	printf("Error creating the thread\n");
        	return -1;
            }
        }

        for (int i = 0; i < numCustomers; i++) {
            rc=pthread_join(threads[i], NULL);
            
            if(rc!=0){
        	printf("Error joining the thread\n");
        	return -1;
            }
        }

        printf("\nAll customers done.\n");

        pthread_cancel(monitorThread);
        pthread_join(monitorThread, NULL);
        
        pthread_mutex_destroy(&shared.lock);
        pthread_mutex_destroy(&idLock);
        pthread_mutex_destroy(&menuMutexLock);
        sem_destroy(&customerSemaphore);
    }

    return 0;
}
