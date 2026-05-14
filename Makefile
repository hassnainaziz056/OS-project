outputfile:
	gcc main.c -o main -lpthread
	touch input.txt

code.o:
	gcc -c main.c

clean:
	rm -f *.o main

run:
	./main

